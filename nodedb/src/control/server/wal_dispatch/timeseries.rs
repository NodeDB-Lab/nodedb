// SPDX-License-Identifier: BUSL-1.1

//! WAL append dispatch + payload encoders for the columnar-family engines
//! (`PhysicalPlan::Timeseries` and the columnar batch/DML records).

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::TimeseriesOp;

use crate::control::security::credential::CredentialStore;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::WalAppender;

/// Inputs of [`wal_append_timeseries_op`].
pub(super) struct TimeseriesAppend<'a> {
    pub wal: WalAppender<'a>,
    pub tenant_id: TenantId,
    pub vshard_id: VShardId,
    pub database_id: DatabaseId,
    pub op: &'a TimeseriesOp,
    /// Threaded through solely for the per-collection `wal=false` bypass.
    pub credentials: Option<&'a CredentialStore>,
    /// The instant decided elsewhere for the ingest's untimed rows (see
    /// `WalAppendRequest::now_override`).
    pub now_override: Option<u64>,
}

/// What [`wal_append_timeseries_op`] appended and resolved.
pub(super) struct TimeseriesAppendOutcome {
    /// LSN for an ingest or truncate, `None` for a scan. A `wal=false` ingest
    /// carries its `ProposalApplied` marker's LSN inside a replicated
    /// proposal's apply, and `None` outside one.
    pub lsn: Option<Lsn>,
    /// The instant an ingest's untimed rows take. `Some` for every ingest,
    /// WAL-bypassed or not, so the live apply stores the same rows restart
    /// replay does.
    pub resolved_now_ms: Option<u64>,
}

/// Append the WAL record for a `TimeseriesOp`.
///
/// An ingest resolves its stamp here, once: `now_override` when it was
/// decided elsewhere (a replicated entry's leader stamp), else the
/// millisecond of a fresh ordinal of this node's system-time clock. It is
/// the `_ts_system` of the batch's bitemporal rows and the default timestamp
/// of its untimed rows. The record carries it, and the live apply receives
/// it as `resolved_now_ms`.
pub(super) fn wal_append_timeseries_op(
    append: TimeseriesAppend<'_>,
) -> crate::Result<TimeseriesAppendOutcome> {
    let TimeseriesAppend {
        wal,
        tenant_id,
        vshard_id,
        database_id,
        op,
        credentials,
        now_override,
    } = append;
    let outcome = match op {
        TimeseriesOp::Ingest {
            collection,
            payload,
            format,
            provenance,
            rls_write_check,
            ..
        } => {
            let now_ms = match now_override {
                Some(now_ms) => now_ms,
                None => wal.ordinal_now_ms()?,
            };
            // WAL bypass: skip WAL if collection has wal=false in timeseries_config.
            let bypassed = credentials.is_some_and(|creds| {
                matches!(
                    creds.catalog().get_collection(
                        database_id,
                        tenant_id.as_u64(),
                        collection.as_str(),
                    ),
                    Ok(Some(coll)) if coll
                        .get_timeseries_config()
                        .is_some_and(|config| {
                            config.get("wal").and_then(|v| v.as_str()) == Some("false")
                        })
                )
            });
            let lsn = if bypassed {
                // WAL bypassed: the rows since the last flush are lost on a
                // crash. A replicated proposal's apply still records its key,
                // in a payload-free marker that stands in for the forward
                // record, so a second committed copy of the proposal is
                // skipped after a restart. Outside a proposal's apply nothing
                // is appended.
                wal.append_proposal_applied(tenant_id, vshard_id, database_id)?
            } else {
                let wal_payload = encode_timeseries_ingest_payload(TimeseriesIngestRecord {
                    collection: collection.as_str(),
                    payload,
                    provenance: provenance.as_ref(),
                    rls_write_check,
                    format,
                    default_timestamp_ms: i64::try_from(now_ms).unwrap_or(i64::MAX),
                })?;
                Some(wal.append_timeseries_batch(
                    tenant_id,
                    vshard_id,
                    database_id,
                    &wal_payload,
                )?)
            };
            TimeseriesAppendOutcome {
                lsn,
                resolved_now_ms: Some(now_ms),
            }
        }
        // `restart_identity` is applied by the Control Plane after dispatch,
        // against the sequence store; the Data-Plane record carries only what
        // replay re-applies.
        TimeseriesOp::Truncate {
            collection,
            restart_identity: _,
        } => {
            let wal_payload =
                encode_columnar_truncate_payload(collection.as_str(), None, false, None)?;
            TimeseriesAppendOutcome {
                lsn: Some(wal.append_timeseries_truncate(
                    tenant_id,
                    vshard_id,
                    database_id,
                    &wal_payload,
                )?),
                resolved_now_ms: None,
            }
        }
        // A refresh cut writes no row, and every replica applies it at its
        // log position, so no forward record replays it: a cut replayed after
        // later records would cut at different rows. A replicated proposal's
        // apply records its key in a payload-free marker, so a second
        // committed copy is skipped after a restart. The Data Plane skips a
        // repeated `refresh_id` on its own as well.
        TimeseriesOp::RefreshAggregate { .. } => TimeseriesAppendOutcome {
            lsn: wal.append_proposal_applied(tenant_id, vshard_id, database_id)?,
            resolved_now_ms: None,
        },
        // Reads / read-only resolve pass, and partition maintenance, which
        // changes no row — no engine mutation here.
        TimeseriesOp::Scan { .. }
        | TimeseriesOp::ResolveIngest(_)
        | TimeseriesOp::Partitions { .. }
        | TimeseriesOp::ReadAggregate { .. } => TimeseriesAppendOutcome {
            lsn: None,
            resolved_now_ms: None,
        },
    };
    Ok(outcome)
}

/// Encode the payload of a `ColumnarTruncate` / `TimeseriesTruncate` WAL
/// record. The record type names the engine. `system_from`, `erase_history`
/// and `provenance` are those of `ColumnarOp::Truncate`: a timeseries
/// truncate passes `None`, `false` and `None`.
pub(crate) fn encode_columnar_truncate_payload(
    collection: &str,
    system_from: Option<i64>,
    erase_history: bool,
    provenance: Option<&nodedb_types::sync::wire::SyncProvenance>,
) -> crate::Result<Vec<u8>> {
    let record = nodedb_types::columnar::ColumnarTruncateWalRecord {
        collection: collection.to_string(),
        system_from,
        erase_history,
        provenance: provenance.cloned(),
    };
    zerompk::to_msgpack_vec(&record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal columnar truncate: {e}"),
    })
}

/// One timeseries ingest's `TimeseriesBatch` WAL record.
pub(crate) struct TimeseriesIngestRecord<'a> {
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub provenance: Option<&'a nodedb_types::sync::wire::SyncProvenance>,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The payload's ingest format: payload bytes alone cannot distinguish ILP
    /// from row MessagePack.
    pub format: &'a str,
    /// The timestamp, in epoch milliseconds, of every row that carries none.
    pub default_timestamp_ms: i64,
}

/// Encode a timeseries ingest's `TimeseriesBatch` WAL record or redo
/// sub-record: the seven-element tuple `("timeseries", collection, payload,
/// provenance, format, default_timestamp_ms, rls_write_check)`. Every timeseries ingest record
/// takes this shape. Replay stamps untimed rows with the carried instant, so
/// they store the rows the live apply stored.
pub(crate) fn encode_timeseries_ingest_payload(
    record: TimeseriesIngestRecord<'_>,
) -> crate::Result<Vec<u8>> {
    let TimeseriesIngestRecord {
        collection,
        payload,
        provenance,
        format,
        default_timestamp_ms,
        rls_write_check,
    } = record;
    zerompk::to_msgpack_vec(&(
        "timeseries",
        collection,
        payload,
        provenance,
        format,
        default_timestamp_ms,
        rls_write_check,
    ))
    .map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal timeseries ingest: {e}"),
    })
}

/// One columnar insert's `TimeseriesBatch` WAL record.
pub(crate) struct ColumnarBatchRecord<'a> {
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub provenance: Option<&'a nodedb_types::sync::wire::SyncProvenance>,
    /// Per-row surrogates, index-aligned with the rows in `payload`.
    pub surrogates: &'a [nodedb_types::Surrogate],
    /// What a row whose primary key already exists does.
    pub conflict_policy: &'a crate::wal::ColumnarConflictPolicy,
    /// System-time ordinal of the first row of a bitemporal insert.
    pub system_from: Option<i64>,
    /// The stamps of each row of a RESTORE re-issue, index-aligned with the
    /// rows in `payload`. Empty for every other insert.
    pub restored_versions: &'a [nodedb_types::columnar::RestoredVersion],
}

/// Encode the payload of a `TimeseriesBatch` WAL record for a columnar batch.
/// Produces the map-shaped `ColumnarWalRecord` (`kind = "columnar"`), distinct
/// from the timeseries tuple so `decode_batch_record` routes correctly. The
/// record carries the insert's conflict policy, so replay skips, merges or
/// replaces each row exactly as the live insert did.
pub(crate) fn encode_columnar_batch_payload(
    record: ColumnarBatchRecord<'_>,
) -> crate::Result<Vec<u8>> {
    let ColumnarBatchRecord {
        collection,
        payload,
        provenance,
        surrogates,
        conflict_policy,
        system_from,
        restored_versions,
    } = record;
    let record = nodedb_types::columnar::ColumnarWalRecord {
        kind: "columnar".to_string(),
        collection: collection.to_string(),
        payload: payload.to_vec(),
        provenance: provenance.cloned(),
        surrogates: surrogates.to_vec(),
        conflict_policy: conflict_policy.encode()?,
        system_from,
        restored_versions: restored_versions.to_vec(),
    };
    zerompk::to_msgpack_vec(&record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal columnar batch: {e}"),
    })
}

/// Encode the payload of a `TimeseriesBatch` WAL record for a columnar
/// predicate DML. Produces `ColumnarDmlWalRecord` carrying the predicate and
/// field assignments — not row post-images, since matches are re-scanned at apply.
pub(crate) fn encode_columnar_dml_payload(
    collection: &str,
    is_update: bool,
    filters: &[u8],
    updates: &[(String, nodedb_physical::physical_plan::UpdateValue)],
    system_from: Option<i64>,
) -> crate::Result<Vec<u8>> {
    let record = nodedb_types::columnar::ColumnarDmlWalRecord {
        kind: "columnar_dml".to_string(),
        collection: collection.to_string(),
        is_update,
        filters: filters.to_vec(),
        updates: crate::wal::encode_columnar_dml_updates(updates)?,
        system_from,
    };
    zerompk::to_msgpack_vec(&record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal columnar dml: {e}"),
    })
}

/// Encode the payload of a `TimeseriesBatch` WAL record for a columnar
/// resolved-row-set DML. Produces `ColumnarResolvedDmlWalRecord` carrying concrete
/// row images already resolved — never a predicate. `updates` empty for a delete row.
/// `new_surrogates` is `ColumnarOp::ResolvedUpdate::new_surrogates`.
/// `provenance` is a sync delete's frame provenance, `None` for any other write.
pub(crate) fn encode_columnar_resolved_dml_payload(
    collection: &str,
    is_update: bool,
    rows: &[(nodedb_types::Value, Vec<nodedb_types::Value>)],
    new_surrogates: &[Option<nodedb_types::Surrogate>],
    pks: &[nodedb_types::Value],
    system_from: Option<i64>,
    provenance: Option<&nodedb_types::sync::wire::SyncProvenance>,
) -> crate::Result<Vec<u8>> {
    let to_msgpack = |v: &nodedb_types::Value| {
        nodedb_types::value_to_msgpack(v).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("wal columnar resolved dml row: {e}"),
        })
    };
    let wal_rows = if is_update {
        let moved = crate::control::wal_replication::aligned_new_surrogates(
            collection,
            rows.len(),
            new_surrogates,
        )?;
        rows.iter()
            .zip(moved)
            .map(|((pk, new_row), new_surrogate)| {
                Ok(nodedb_types::columnar::ColumnarResolvedDmlWalRow {
                    pk_msgpack: to_msgpack(pk)?,
                    new_row_msgpack: to_msgpack(&nodedb_types::Value::Array(new_row.clone()))?,
                    new_surrogate,
                })
            })
            .collect::<crate::Result<Vec<_>>>()?
    } else {
        pks.iter()
            .map(|pk| {
                Ok(nodedb_types::columnar::ColumnarResolvedDmlWalRow {
                    pk_msgpack: to_msgpack(pk)?,
                    new_row_msgpack: Vec::new(),
                    new_surrogate: None,
                })
            })
            .collect::<crate::Result<Vec<_>>>()?
    };
    let record = nodedb_types::columnar::ColumnarResolvedDmlWalRecord {
        kind: "columnar_resolved_dml".to_string(),
        collection: collection.to_string(),
        is_update,
        rows: wal_rows,
        system_from,
        provenance: provenance.cloned(),
    };
    zerompk::to_msgpack_vec(&record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal columnar resolved dml: {e}"),
    })
}

#[cfg(test)]
#[path = "timeseries_tests.rs"]
mod tests;
