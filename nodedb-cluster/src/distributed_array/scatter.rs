// SPDX-License-Identifier: BUSL-1.1

//! Fan-out helpers for array distributed operations.
//!
//! Two entry points:
//! - `fan_out` — broadcast one request to all listed shards (slice, agg,
//!   surrogate scan).
//! - `fan_out_partitioned` — send a different payload to each shard.
//!
//! Both functions dispatch concurrently via `FuturesUnordered`, apply a
//! per-shard `tokio::time::timeout`, and wrap each call in the cluster
//! `CircuitBreaker`. Any shard failure is propagated as `Err` — partial
//! results are not silently dropped. The error names the failing shard.

use std::sync::Arc;

use futures::StreamExt;

use crate::circuit_breaker::CircuitBreaker;
use crate::error::{ClusterError, Result};
use crate::wire::{VShardEnvelope, VShardMessageType};

/// Dispatch one shard call with one automatic retry on `WrongOwner`.
///
/// When a shard returns `WrongOwner` it means the coordinator's routing table
/// was stale at the time the request was built. The `ShardRpcDispatch`
/// implementor holds a live reference to the `RoutingTable` (updated by the
/// `CacheApplier` on every committed `RoutingChange`), so re-issuing the same
/// envelope lets the implementor route it to the current owner without any
/// explicit routing-refresh API call on the coordinator side. A second
/// `WrongOwner` propagates as an error — we do not loop.
async fn call_with_wrong_owner_retry(
    dispatch: &Arc<dyn ShardRpcDispatch>,
    env: VShardEnvelope,
    timeout_ms: u64,
) -> std::result::Result<VShardEnvelope, ClusterError> {
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(timeout_ms),
        dispatch.call(env.clone(), timeout_ms),
    )
    .await;

    match result {
        Ok(Ok(resp)) => return Ok(resp),
        Ok(Err(ClusterError::WrongOwner { .. })) => {
            // Retry once: the dispatch impl will re-read the live routing table.
        }
        Ok(Err(e)) => return Err(e),
        Err(_elapsed) => {
            return Err(ClusterError::ShardTimeout {
                vshard_id: env.vshard_id,
                elapsed_ms: timeout_ms,
            });
        }
    }

    // Second attempt — propagate whatever error arises, including a second WrongOwner.
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(timeout_ms),
        dispatch.call(env.clone(), timeout_ms),
    )
    .await;

    match result {
        Ok(Ok(resp)) => Ok(resp),
        Ok(Err(e)) => Err(e),
        Err(_elapsed) => Err(ClusterError::ShardTimeout {
            vshard_id: env.vshard_id,
            elapsed_ms: timeout_ms,
        }),
    }
}

use super::rpc::ShardRpcDispatch;

/// A fan-out failure and the shard it names.
#[derive(Debug, thiserror::Error)]
#[error("array shard {vshard_id}: {error}")]
pub struct ShardFailure {
    /// The shard whose call failed.
    pub vshard_id: u32,
    /// Why it failed.
    #[source]
    pub error: ClusterError,
}

/// The error of an array coordinator call.
#[derive(Debug, thiserror::Error)]
pub enum ArrayCoordError {
    /// A shard call failed. The failure names the shard.
    #[error(transparent)]
    Shard(#[from] ShardFailure),
    /// The coordinator failed outside any shard call, such as an encode.
    #[error(transparent)]
    Coordinator(#[from] ClusterError),
}

/// Classify whether a shard error should count against the peer circuit breaker.
///
/// `WrongOwner` is a transient routing/ownership-churn signal, not a peer-health
/// failure: during a rebalance or leadership cut-over a perfectly healthy shard
/// answers `WrongOwner` until the coordinator's routing table catches up (the
/// single retry in `call_with_wrong_owner_retry` already re-reads the live
/// table). Counting it as a liveness failure would open the shared breaker and
/// then fast-fail healthy shards' read and maintenance calls with `CircuitOpen`.
/// `WrongOwner` and a typed verdict from a shard that answered are excluded.
/// Every genuine transport/timeout/unreachable error still counts, mirroring
/// `RetryPolicy::is_retryable`'s conservative policy.
fn counts_against_breaker(err: &ClusterError) -> bool {
    match err {
        ClusterError::WrongOwner { .. } => false,
        // A typed verdict comes from a healthy shard that answered.
        ClusterError::DataPlane { .. }
        | ClusterError::ShardExecution { .. }
        | ClusterError::StreamTerminal { .. } => false,
        // The breaker counts peer liveness, not the send fate of
        // `is_lost_answer`. An unresponsive peer is what the breaker sheds
        // load from, so a lost answer counts like any other liveness failure.
        ClusterError::ShardTimeout { .. } | ClusterError::Unanswered { .. } => true,
        ClusterError::Raft(_)
        | ClusterError::VShardNotMapped { .. }
        | ClusterError::GroupNotFound { .. }
        | ClusterError::LearnerNotCaughtUp { .. }
        | ClusterError::MigrationInProgress { .. }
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
        | ClusterError::ShufflePush(_)
        | ClusterError::RemoteUntyped { .. } => true,
    }
}

/// Parameters governing a single fan-out round.
pub struct FanOutParams {
    /// Shard IDs to contact (broadcast target list).
    pub shard_ids: Vec<u32>,
    /// Per-shard RPC timeout in milliseconds.
    pub timeout_ms: u64,
    /// Source node ID (used to tag outgoing envelopes).
    pub source_node: u64,
}

/// Parameters for a partitioned fan-out where each shard receives a
/// different payload. `per_shard` entries are `(vshard_id, payload_bytes)`.
pub struct FanOutPartitionedParams {
    /// Per-shard RPC timeout in milliseconds.
    pub timeout_ms: u64,
    /// Source node ID (used to tag outgoing envelopes).
    pub source_node: u64,
}

/// Send `req_bytes` to every shard listed in `params` and collect responses.
///
/// Each shard RPC runs concurrently via `FuturesUnordered`. Per-shard
/// timeouts are enforced by `tokio::time::timeout`. The circuit breaker
/// is checked before each call and updated on success/failure. Any shard
/// error causes the whole fan-out to return `Err` — the coordinator
/// decides whether to retry.
///
/// Returns `Vec<(shard_id, response_payload_bytes)>` in arrival order.
pub async fn fan_out(
    params: &FanOutParams,
    opcode: u32,
    req_bytes: &[u8],
    dispatch: &Arc<dyn ShardRpcDispatch>,
    circuit_breaker: &CircuitBreaker,
) -> std::result::Result<Vec<(u32, Vec<u8>)>, ShardFailure> {
    if params.shard_ids.is_empty() {
        return Ok(Vec::new());
    }

    // Build one future per shard and collect via FuturesUnordered for
    // true concurrency (no sequential .await loop).
    let mut futs = futures::stream::FuturesUnordered::new();

    for &shard_id in &params.shard_ids {
        let failed = |error| ShardFailure {
            vshard_id: shard_id,
            error,
        };
        // Circuit-breaker gate: treat shard_id as the peer identifier.
        let admission = circuit_breaker.check(shard_id as u64).map_err(failed)?;

        let env = VShardEnvelope::new(
            msg_type_from_opcode(opcode).map_err(failed)?,
            params.source_node,
            0, // target_node resolved by the dispatch impl
            shard_id,
            req_bytes.to_vec(),
        );
        let timeout_ms = params.timeout_ms;
        let dispatch = Arc::clone(dispatch);
        let cb_shard = shard_id;

        futs.push(async move {
            match call_with_wrong_owner_retry(&dispatch, env, timeout_ms).await {
                Ok(resp) => Ok((cb_shard, admission, resp.payload)),
                Err(e) => Err((cb_shard, admission, e)),
            }
        });
    }

    let mut results = Vec::with_capacity(params.shard_ids.len());
    while let Some(outcome) = futs.next().await {
        match outcome {
            Ok((shard_id, admission, payload)) => {
                circuit_breaker.record_success(shard_id as u64, admission);
                results.push((shard_id, payload));
            }
            Err((shard_id, admission, e)) => {
                if counts_against_breaker(&e) {
                    circuit_breaker.record_failure(shard_id as u64, admission);
                }
                return Err(ShardFailure {
                    vshard_id: shard_id,
                    error: e,
                });
            }
        }
    }

    Ok(results)
}

/// Send a distinct payload to each shard and collect responses.
///
/// `per_shard` — `(vshard_id, payload_bytes)` pairs, one per target shard.
/// Returns `(shard_id, response_payload_bytes)` in arrival order.
pub async fn fan_out_partitioned(
    params: &FanOutPartitionedParams,
    opcode: u32,
    per_shard: &[(u32, Vec<u8>)],
    dispatch: &Arc<dyn ShardRpcDispatch>,
    circuit_breaker: &CircuitBreaker,
) -> std::result::Result<Vec<(u32, Vec<u8>)>, ShardFailure> {
    if per_shard.is_empty() {
        return Ok(Vec::new());
    }

    let mut futs = futures::stream::FuturesUnordered::new();

    for (shard_id, payload) in per_shard {
        let failed = |error| ShardFailure {
            vshard_id: *shard_id,
            error,
        };
        let admission = circuit_breaker.check(*shard_id as u64).map_err(failed)?;

        let env = VShardEnvelope::new(
            msg_type_from_opcode(opcode).map_err(failed)?,
            params.source_node,
            0,
            *shard_id,
            payload.clone(),
        );
        let timeout_ms = params.timeout_ms;
        let dispatch = Arc::clone(dispatch);
        let cb_shard = *shard_id;

        futs.push(async move {
            match call_with_wrong_owner_retry(&dispatch, env, timeout_ms).await {
                Ok(resp) => Ok((cb_shard, admission, resp.payload)),
                Err(e) => Err((cb_shard, admission, e)),
            }
        });
    }

    let mut results = Vec::with_capacity(per_shard.len());
    while let Some(outcome) = futs.next().await {
        match outcome {
            Ok((shard_id, admission, payload)) => {
                circuit_breaker.record_success(shard_id as u64, admission);
                results.push((shard_id, payload));
            }
            Err((shard_id, admission, e)) => {
                if counts_against_breaker(&e) {
                    circuit_breaker.record_failure(shard_id as u64, admission);
                }
                return Err(ShardFailure {
                    vshard_id: shard_id,
                    error: e,
                });
            }
        }
    }

    Ok(results)
}

/// Map an opcode constant to a `VShardMessageType`.
///
/// All array opcodes are in the range 80–93 (84–87 unassigned). Any other
/// value is a programming error in the coordinator, not a runtime condition.
fn msg_type_from_opcode(opcode: u32) -> Result<VShardMessageType> {
    match opcode {
        80 => Ok(VShardMessageType::ArrayShardSliceReq),
        81 => Ok(VShardMessageType::ArrayShardSliceResp),
        82 => Ok(VShardMessageType::ArrayShardAggReq),
        83 => Ok(VShardMessageType::ArrayShardAggResp),
        88 => Ok(VShardMessageType::ArrayShardSurrogateBitmapReq),
        89 => Ok(VShardMessageType::ArrayShardSurrogateBitmapResp),
        90 => Ok(VShardMessageType::ArrayShardElementwiseReq),
        91 => Ok(VShardMessageType::ArrayShardElementwiseResp),
        92 => Ok(VShardMessageType::ArrayShardMaintReq),
        93 => Ok(VShardMessageType::ArrayShardMaintResp),
        other => Err(ClusterError::Codec {
            detail: format!("msg_type_from_opcode: unknown array opcode {other}"),
        }),
    }
}

#[cfg(test)]
#[path = "scatter_tests.rs"]
mod tests;
