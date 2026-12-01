// SPDX-License-Identifier: BUSL-1.1

//! Helpers for `array_cluster_exec`: agg-partial finalisation, error mappers,
//! and response-opcode → `VShardMessageType` lookup for the local-dispatch
//! fast path.

use nodedb_array::query::agg_number::{AggNumber, AggScalar};
use nodedb_array::query::aggregate::{AggOutput, AggregateResult, Reducer};
use nodedb_cluster::distributed_array::merge::ArrayAggPartial;
use nodedb_cluster::distributed_array::scatter::{ArrayCoordError, ShardFailure};
use nodedb_cluster::distributed_array::{ArrayAggGroupKey, ArrayAggNumber};
use nodedb_cluster::error::ClusterError;
use nodedb_cluster::wire::VShardMessageType;
use nodedb_types::array_agg::{DistAcc, Moments};

use crate::Error;

/// Raw scalar value for aggregate row map entries.
///
/// Writes as an untagged msgpack scalar — same wire shape as `AggCell` in
/// `data::executor::dispatch::array::aggregate` — so that
/// `decode_payload_to_json` produces clean JSON numbers and nulls.
#[derive(Clone)]
pub(super) enum AggValue {
    Float(f64),
    Int(i64),
    Str(String),
    Bool(bool),
    /// A timestamp dim value in microseconds, written as the naive-instant
    /// ext a slice row writes for the same dim.
    Timestamp(i64),
    Null,
}

impl zerompk::ToMessagePack for AggValue {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        match self {
            AggValue::Float(f) => writer.write_f64(*f),
            AggValue::Int(i) => writer.write_i64(*i),
            AggValue::Str(s) => writer.write_string(s),
            AggValue::Bool(b) => writer.write_boolean(*b),
            AggValue::Timestamp(micros) => writer.write_ext(
                nodedb_types::InstantKind::Naive.ext_type(),
                &micros.to_be_bytes(),
            ),
            AggValue::Null => writer.write_nil(),
        }
    }
}

/// The `group` cell of a grouped row: the dim value, typed as the single-node
/// path writes it. A timestamp dim's milliseconds become a timestamp. A
/// scalar partial carries no group, so it writes NULL.
fn group_cell(key: &ArrayAggGroupKey) -> Result<AggValue, Error> {
    Ok(match key {
        ArrayAggGroupKey::Int64(v) => AggValue::Int(*v),
        ArrayAggGroupKey::TimestampMs(ms) => {
            let dt = nodedb_types::NdbDateTime::from_millis(*ms).map_err(|e| Error::Codec {
                detail: format!("array aggregate: timestamp group {ms} ms: {e}"),
            })?;
            AggValue::Timestamp(dt.micros)
        }
        ArrayAggGroupKey::Float64(v) => AggValue::Float(*v),
        ArrayAggGroupKey::String(s) => AggValue::Str(s.clone()),
        ArrayAggGroupKey::Scalar => AggValue::Null,
    })
}

/// Finalize merged `ArrayAggPartial`s into the same msgpack-map structure
/// the local `ArrayOp::Aggregate` path produces via `encode_agg_rows`.
///
/// Each partial turns back into the engine partial of `reducer` and
/// finalizes through `AggregateResult::finalize`, the one finalizer a
/// single-node read uses, so both topologies answer the same values:
///
/// - A scalar reducer gives one `{"result": v}` row, after `"group"` when
///   it groups. `COUNT` and an integer attr's `SUM` / `MIN` / `MAX` / `MODE`
///   are integers, and a `SUM` past `i64` refuses with SQLSTATE `22003`.
/// - A histogram gives one `{"bin_lo", "bin_hi", "count"}` row per bin.
/// - A median, percentile or mode past its distinct-value budget refuses
///   with SQLSTATE `54000`.
///
/// When `emit_horizon` is set (temporal queries only), a trailing
/// `{"truncated_before_horizon": bool}` summary row is appended, as on the
/// single-node path.
pub(super) fn finalize_agg_partials(
    partials: &[ArrayAggPartial],
    reducer: &nodedb_physical::physical_plan::ArrayReducer,
    group_by_dim: i32,
    truncated_before_horizon: bool,
    emit_horizon: bool,
) -> Result<Vec<std::collections::BTreeMap<String, AggValue>>, Error> {
    let engine = reducer.engine().map_err(|e| Error::BadRequest {
        detail: format!("array aggregate: {e}"),
    })?;
    let is_grouped = group_by_dim >= 0;

    let mut rows: Vec<std::collections::BTreeMap<String, AggValue>> = Vec::new();
    for p in partials {
        let group = if is_grouped {
            Some(group_cell(&p.group_key)?)
        } else {
            None
        };
        let output = partial_result(p, engine)
            .finalize()
            .map_err(finalize_error)?;
        rows.extend(output_rows(group, output)?);
    }
    // A scalar read over no shard partial still answers its one row.
    if partials.is_empty() && !is_grouped {
        let output = AggregateResult::Empty(engine)
            .finalize()
            .map_err(finalize_error)?;
        rows.extend(output_rows(None, output)?);
    }

    // Trailing summary row carrying the below-horizon signal — only for
    // temporal queries, matching the single-node path so both topologies emit
    // the same row shape (non-temporal aggregates carry no summary row).
    if emit_horizon {
        let mut summary = std::collections::BTreeMap::new();
        summary.insert(
            "truncated_before_horizon".to_string(),
            AggValue::Bool(truncated_before_horizon),
        );
        rows.push(summary);
    }

    Ok(rows)
}

/// The engine partial of `reducer` that partial `p` carries.
fn partial_result(p: &ArrayAggPartial, reducer: Reducer) -> AggregateResult {
    let number = |n: ArrayAggNumber| match n.as_i128() {
        Some(v) => AggNumber::Int(v),
        None => AggNumber::Float(n.as_f64()),
    };
    if p.count == 0 {
        // A histogram keeps the bins of a group whose values all fell
        // outside its range.
        return match reducer {
            Reducer::Histogram(spec) if !p.bins.is_empty() => AggregateResult::Histogram {
                spec,
                counts: p.bins.clone(),
            },
            _ => AggregateResult::Empty(reducer),
        };
    }
    match reducer {
        Reducer::Sum => AggregateResult::Sum {
            value: number(p.sum),
            count: p.count,
        },
        Reducer::Count => AggregateResult::Count { count: p.count },
        Reducer::Min => AggregateResult::Min {
            value: number(p.min),
            count: p.count,
        },
        Reducer::Max => AggregateResult::Max {
            value: number(p.max),
            count: p.count,
        },
        Reducer::Mean => AggregateResult::Mean {
            sum: number(p.sum),
            count: p.count,
        },
        Reducer::Median | Reducer::Percentile(_) | Reducer::Mode => AggregateResult::Dist {
            reducer,
            acc: DistAcc::from_dist(p.dist.clone()),
        },
        Reducer::StdDevPop | Reducer::StdDevSamp | Reducer::VarPop | Reducer::VarSamp => {
            AggregateResult::Moments {
                reducer,
                moments: Moments {
                    count: p.count,
                    mean: p.welford_mean,
                    m2: p.welford_m2,
                },
            }
        }
        Reducer::Histogram(spec) => AggregateResult::Histogram {
            spec,
            counts: p.bins.clone(),
        },
    }
}

/// The rows of one finalized partial, after `group` when it groups.
fn output_rows(
    group: Option<AggValue>,
    output: AggOutput,
) -> Result<Vec<std::collections::BTreeMap<String, AggValue>>, Error> {
    let with_group = |mut row: std::collections::BTreeMap<String, AggValue>| {
        if let Some(g) = &group {
            row.insert("group".to_string(), g.clone());
        }
        row
    };
    Ok(match output {
        AggOutput::Scalar(v) => {
            let value = match v {
                Some(AggScalar::Int(i)) => AggValue::Int(i),
                Some(AggScalar::Float(f)) => AggValue::Float(f),
                None => AggValue::Null,
            };
            vec![with_group(std::collections::BTreeMap::from([(
                "result".to_string(),
                value,
            )]))]
        }
        AggOutput::Bins(bins) => bins
            .into_iter()
            .map(|bin| {
                Ok(with_group(std::collections::BTreeMap::from([
                    ("bin_lo".to_string(), AggValue::Float(bin.lo)),
                    ("bin_hi".to_string(), AggValue::Float(bin.hi)),
                    ("count".to_string(), count_value(bin.count)?),
                ])))
            })
            .collect::<Result<_, Error>>()?,
    })
}

/// The statement error of a finalize refusal: `54000` past a distribution
/// budget, `22003` for a value out of range.
fn finalize_error(e: nodedb_array::ArrayError) -> Error {
    match e {
        nodedb_array::ArrayError::AggregateBudgetExceeded { .. } => {
            Error::DataPlane(crate::bridge::envelope::ErrorCode::ProgramLimitExceeded {
                detail: format!("array aggregate: {e}"),
            })
        }
        other => out_of_range(other.to_string()),
    }
}

fn out_of_range(detail: String) -> Error {
    Error::NumericValueOutOfRange {
        detail: format!("array aggregate: {detail}"),
    }
}

fn count_value(count: u64) -> Result<AggValue, Error> {
    i64::try_from(count)
        .map(AggValue::Int)
        .map_err(|_| out_of_range(format!("count {count} is out of range for bigint")))
}

/// One msgpack array holding the already-encoded `rows`, the shape a local
/// array read answers with. More rows than a msgpack array holds refuse with
/// SQLSTATE `54000`.
pub(super) fn encode_row_array(rows: &[Vec<u8>]) -> Result<Vec<u8>, Error> {
    let mut out = Vec::with_capacity(5 + rows.iter().map(Vec::len).sum::<usize>());
    write_array_header(&mut out, rows.len())?;
    for row in rows {
        out.extend_from_slice(row);
    }
    Ok(out)
}

/// Write the msgpack array header for `len` elements. A msgpack array holds at
/// most `u32::MAX` elements.
fn write_array_header(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    if let Ok(fix) = u8::try_from(len)
        && fix <= 15
    {
        out.push(0x90 | fix);
    } else if let Ok(short) = u16::try_from(len) {
        out.push(0xdc);
        out.extend_from_slice(&short.to_be_bytes());
    } else if let Ok(long) = u32::try_from(len) {
        out.push(0xdd);
        out.extend_from_slice(&long.to_be_bytes());
    } else {
        return Err(Error::DataPlane(
            crate::bridge::envelope::ErrorCode::ProgramLimitExceeded {
                detail: format!(
                    "array read: {len} rows exceed the msgpack array limit of {}. \
                     Narrow the read to fewer rows.",
                    u32::MAX
                ),
            },
        ));
    }
    Ok(())
}

/// Map an array coordinator error to an [`Error`].
///
/// A request that never reached its shard ran nothing. It answers the
/// definite, retryable `NoLeader` for that vShard. `NoLeader` never moves
/// the gateway's routing hint. Every other error maps as [`cluster_err`].
pub(super) fn coord_err(e: ArrayCoordError) -> Error {
    match e {
        ArrayCoordError::Shard(ShardFailure { vshard_id, error }) if error.is_unsent() => {
            tracing::debug!(vshard_id, %error, "array shard request never reached its shard");
            Error::NoLeader {
                vshard_id: crate::types::VShardId::new(vshard_id),
            }
        }
        ArrayCoordError::Shard(ShardFailure { error, .. })
        | ArrayCoordError::Coordinator(error) => cluster_err(error),
    }
}

pub(super) fn cluster_err(e: ClusterError) -> Error {
    match e {
        // A shard did not answer within its timeout: surface as a deterministic
        // deadline rather than an opaque internal error, matching the
        // `TypedClusterError::DeadlineExceeded` mapping used elsewhere. A
        // sent request with no answer can have run, so it takes the same class.
        lost if lost.is_lost_answer() => Error::DeadlineExceeded {
            request_id: crate::types::RequestId::new(0),
        },
        // A shard's Data-Plane verdict keeps its code, so the statement
        // renders the SQLSTATE a single-node execution renders.
        ClusterError::DataPlane { code } => Error::DataPlane(code.into()),
        // A shard's typed execution error is rebuilt, so the statement
        // renders the SQLSTATE a single-node execution renders.
        ClusterError::ShardExecution { error, .. } | ClusterError::StreamTerminal { error, .. } => {
            Error::from(*error)
        }
        // The shard still refused after the fan-out's reroute retry. The
        // vShard's owner is moving, so the client retries the statement.
        ClusterError::WrongOwner {
            vshard_id,
            expected_owner_node,
        } => match expected_owner_node {
            // `WrongOwner` names the owner without a term.
            Some(leader_node) => Error::NotLeader {
                vshard_id: crate::types::VShardId::new(vshard_id),
                leader_node,
                leader_addr: String::new(),
                leader_term: 0,
            },
            None => Error::NoLeader {
                vshard_id: crate::types::VShardId::new(vshard_id),
            },
        },
        // The vShard is moving to another node. It has no serving owner
        // until the cut-over, so the client retries the statement.
        ClusterError::MigrationInProgress { vshard_id } => Error::NoLeader {
            vshard_id: crate::types::VShardId::new(vshard_id),
        },
        // Cluster machinery faults. The client can act on none of them.
        other @ (ClusterError::Raft(_)
        | ClusterError::VShardNotMapped { .. }
        | ClusterError::GroupNotFound { .. }
        | ClusterError::LearnerNotCaughtUp { .. }
        | ClusterError::MigrationPauseBudgetExceeded { .. }
        | ClusterError::NodeUnreachable { .. }
        | ClusterError::GhostNotFound { .. }
        | ClusterError::Transport { .. }
        | ClusterError::Storage { .. }
        | ClusterError::Codec { .. }
        | ClusterError::UnsupportedWireVersion { .. }
        | ClusterError::CircuitOpen { .. }
        | ClusterError::JoinGroupDisappeared { .. }
        | ClusterError::JoinCommitTimeout { .. }
        | ClusterError::ReadIndexNotLeader { .. }
        | ClusterError::ReadIndexTimeout { .. }
        | ClusterError::Config { .. }
        | ClusterError::MigrationCheckpoint(_)
        | ClusterError::MigrationRecovery(_)
        | ClusterError::Calvin(_)
        | ClusterError::SnapshotCrcMismatch { .. }
        | ClusterError::SnapshotOffsetRegression { .. }
        | ClusterError::PartialSnapshotCorrupt { .. }
        | ClusterError::PartialSnapshotCleanupFailed { .. }
        | ClusterError::SnapshotApplyFailed { .. }
        | ClusterError::Mirror(_)
        | ClusterError::BspBarrier(_)
        | ClusterError::VectorGather(_)
        | ClusterError::SpatialGather(_)
        | ClusterError::Bm25Gather(_)
        | ClusterError::TsGather(_)
        // The guards above take these. They stay named for exhaustiveness.
        | ClusterError::ShardTimeout { .. }
        | ClusterError::Unanswered { .. }
        | ClusterError::ShufflePush(_)
        | ClusterError::RemoteUntyped { .. }) => Error::Internal {
            detail: format!("array cluster: {other}"),
        },
    }
}

pub(super) fn encode_err(e: zerompk::Error) -> Error {
    Error::Serialization {
        format: "msgpack".into(),
        detail: format!("array cluster encode: {e}"),
    }
}

/// Map a numeric response opcode (81, 83, 89, 91, 93) to its
/// `VShardMessageType`.
///
/// Used by the local-dispatch fast path to build the response envelope without
/// going through the QUIC transport layer.
pub(super) fn array_resp_msg_type(opcode: u32) -> Option<VShardMessageType> {
    match opcode {
        81 => Some(VShardMessageType::ArrayShardSliceResp),
        83 => Some(VShardMessageType::ArrayShardAggResp),
        89 => Some(VShardMessageType::ArrayShardSurrogateBitmapResp),
        91 => Some(VShardMessageType::ArrayShardElementwiseResp),
        93 => Some(VShardMessageType::ArrayShardMaintResp),
        _ => None,
    }
}

#[cfg(test)]
#[path = "array_cluster_helpers_tests.rs"]
mod tests;
