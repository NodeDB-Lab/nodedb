// SPDX-License-Identifier: BUSL-1.1

//! Classify the columnar-storage-family engine ops (`ColumnarOp`,
//! `TimeseriesOp`, `TextOp`, `SpatialOp`) into an optional `ReplicatedWrite`.
//!
//! Each function is exhaustive over its op enum: a new variant is a compile error.

#![deny(clippy::wildcard_enum_match_arm)]

use super::super::types::ReplicatedWrite;
use super::columnar;
use super::columnar::ColumnarIngestFields;
use super::entry::{encode_provenance, encode_returning};
use nodedb_physical::physical_plan::{ColumnarOp, SpatialOp, TextOp, TimeseriesOp};

/// Encode a `ColumnarOp` write variant, `Ok(None)` for scans, or an error when
/// the op cannot be replicated safely. `Update`/`Delete` refuse when
/// `rls_write_check.has_predicate()` — see the arm below.
pub(super) fn columnar_write(op: &ColumnarOp) -> crate::Result<Option<ReplicatedWrite>> {
    Ok(Some(match op {
        ColumnarOp::Insert {
            collection,
            payload,
            format,
            intent,
            on_conflict_updates,
            surrogates,
            schema_bytes,
            provenance,
            // wal_lsn omitted: a follower allocates its own LSN at apply time.
            wal_lsn: _,
            // Not on the wire: the data group's leader reserves the rows' run
            // as it admits the entry (`ReplicatedEntry::system_ordinal`), and
            // every replica's funnel stamps that run.
            system_from: _,
            restored_versions,
            // Plain insert: policy decided at plan time. ON CONFLICT DO UPDATE defers —
            // its merged row exists only in the handler, so the guard below refuses it.
            rls_write_check,
            returning,
            rls_filters,
        } => {
            refuse_governed_merge(collection.as_str(), on_conflict_updates, rls_write_check)?;
            columnar::columnar_ingest(ColumnarIngestFields {
                collection: collection.as_str(),
                payload,
                format,
                intent: *intent,
                on_conflict_updates,
                surrogates,
                schema_bytes,
                restored_versions,
                provenance: encode_provenance(provenance),
                returning: encode_returning(returning),
                rls_filters,
            })
        }
        // A governed predicate needs a writing identity a follower lacks — must
        // resolve to a concrete row set before reaching this encoder.
        ColumnarOp::Delete {
            collection,
            filters,
            // Not on the wire: the data group's leader stamps the entry
            // (`ReplicatedEntry::system_ordinal`), as for `Update` below.
            system_from: _,
            rls_write_check,
            system_time,
            returning,
            rls_filters,
        } => {
            refuse_governed_predicate_dml(collection.as_str(), rls_write_check)?;
            refuse_snapshot_predicate_dml(collection.as_str(), system_time)?;
            columnar::bulk_delete(
                collection.as_str(),
                filters,
                encode_returning(returning),
                rls_filters,
            )
        }
        ColumnarOp::Update {
            collection,
            filters,
            updates,
            // Not on the wire: the data group's leader stamps the entry
            // (`ReplicatedEntry::system_ordinal`), as for an insert.
            system_from: _,
            rls_write_check,
            system_time,
            returning,
            rls_filters,
        } => {
            refuse_governed_predicate_dml(collection.as_str(), rls_write_check)?;
            refuse_snapshot_predicate_dml(collection.as_str(), system_time)?;
            columnar::bulk_update(
                collection.as_str(),
                filters,
                updates,
                encode_returning(returning),
                rls_filters,
            )
        }

        // Already resolved: the wire shape carries the row set, never a
        // predicate, so no refusal check is needed.
        ColumnarOp::ResolvedUpdate {
            collection,
            rows,
            // Not on the wire, as for `Update` above.
            system_from: _,
            rls_write_check: _,
            returning,
            rls_filters,
        } => columnar::bulk_resolved_update(
            collection.as_str(),
            rows,
            encode_returning(returning),
            rls_filters,
        )?,
        ColumnarOp::ResolvedDelete {
            collection,
            pks,
            // Not on the wire, as for `Update` above.
            system_from: _,
            rls_write_check: _,
            provenance,
            returning,
            rls_filters,
        } => columnar::bulk_resolved_delete(
            collection.as_str(),
            pks,
            encode_provenance(provenance),
            encode_returning(returning),
            rls_filters,
        )?,

        // Refused at injection under a write policy, so no predicate to
        // resolve; replicates as a plain whole-collection clear.
        ColumnarOp::Truncate {
            collection,
            restart_identity,
            // Not on the wire, as for `Update` above.
            system_from: _,
            erase_history,
            provenance,
        } => columnar::truncate(
            collection.as_str(),
            *restart_identity,
            *erase_history,
            encode_provenance(provenance),
        ),

        // Not a write — reads/scans. `ResolveDml` only reports the row set a DML touches.
        ColumnarOp::Scan { .. }
        | ColumnarOp::MaterializeScan { .. }
        | ColumnarOp::ResolveDml { .. } => return Ok(None),
    }))
}

/// Refuse `INSERT ... ON CONFLICT DO UPDATE` on a governed collection: its
/// merged row exists only in the handler, and a follower has no writing
/// identity to evaluate the compiled predicate against.
fn refuse_governed_merge(
    collection: &str,
    on_conflict_updates: &[(String, nodedb_physical::physical_plan::UpdateValue)],
    rls_write_check: &nodedb_types::RlsWriteCheck,
) -> crate::Result<()> {
    if on_conflict_updates.is_empty() || !rls_write_check.has_predicate() {
        return Ok(());
    }
    Err(crate::Error::PlanError {
        detail: format!(
            "INSERT ... ON CONFLICT DO UPDATE on '{collection}' cannot be replicated because it \
             carries an RLS write policy: the merged row exists only where it is persisted, and a \
             follower has no writing identity to evaluate the policy against. It must be resolved \
             to a concrete row set before it is proposed."
        ),
    })
}

/// Refuse a predicate `UPDATE` / `DELETE` on a collection that carries an RLS
/// write policy — see [`columnar_write`]'s `Delete` / `Update` arms for the
/// full reasoning.
/// Refuse a columnar predicate UPDATE/DELETE that matches at any scope but
/// the current state. Every replica re-derives the matches over its current
/// state, so a snapshot-scoped match cannot replicate as a predicate. A
/// block's predicate write stages instead.
fn refuse_snapshot_predicate_dml(
    collection: &str,
    system_time: &nodedb_types::SystemTimeScope,
) -> crate::Result<()> {
    if system_time.is_current() {
        return Ok(());
    }
    Err(crate::Error::PlanError {
        detail: format!(
            "columnar predicate UPDATE/DELETE on '{collection}' matching at {system_time:?} \
             cannot be replicated as a predicate: a replica matches the current state"
        ),
    })
}

fn refuse_governed_predicate_dml(
    collection: &str,
    rls_write_check: &nodedb_types::RlsWriteCheck,
) -> crate::Result<()> {
    if rls_write_check.has_predicate() {
        return Err(crate::Error::PlanError {
            detail: format!(
                "columnar predicate UPDATE/DELETE on '{collection}' cannot be replicated as a \
                 predicate because it carries an RLS write policy: a follower has no writing \
                 identity to evaluate the predicate against. It must be resolved to a concrete \
                 row set before it is proposed."
            ),
        });
    }
    Ok(())
}

/// Encode a `TimeseriesOp` write variant into its `ReplicatedWrite` wire
/// shape, or `None` for scans.
pub(super) fn timeseries_write(op: &TimeseriesOp) -> Option<ReplicatedWrite> {
    Some(match op {
        TimeseriesOp::Ingest {
            collection,
            payload,
            format,
            // wal_lsn omitted: a follower allocates its own LSN at apply time.
            wal_lsn: _,
            surrogates,
            provenance,
            // Not replicated, same reason as `ColumnarOp::Insert` above.
            rls_write_check: _,
            returning,
            rls_filters,
        } => columnar::timeseries_ingest(columnar::TimeseriesIngestFields {
            collection: collection.as_str(),
            payload,
            format,
            surrogates,
            // Read once, here on the proposer. Every replica stamps the batch
            // with the millisecond of the ordinal the entry's leader assigns
            // (`decode::entry`), and with this instant only for an entry no
            // leader stamped.
            default_timestamp_ms: crate::engine::kv::current_ms() as i64,
            provenance: encode_provenance(provenance),
            returning: encode_returning(returning),
            rls_filters,
        }),

        TimeseriesOp::Truncate {
            collection,
            restart_identity,
        } => columnar::timeseries_truncate(collection.as_str(), *restart_identity),

        TimeseriesOp::RefreshAggregate { collection, cut } => {
            ReplicatedWrite::TimeseriesAggregateRefresh {
                collection: collection.as_str().to_owned(),
                cut: cut.clone(),
            }
        }

        // Not a write — reads / scans, the read-only resolve pass, and
        // partition maintenance, which changes no row.
        TimeseriesOp::Scan { .. }
        | TimeseriesOp::ResolveIngest(_)
        | TimeseriesOp::Partitions { .. }
        | TimeseriesOp::ReadAggregate { .. } => return None,
    })
}

/// Encode a `TextOp` write variant into its `ReplicatedWrite` wire shape, or
/// `None` for the search / DDL-config variants.
pub(super) fn text_write(op: &TextOp) -> Option<ReplicatedWrite> {
    Some(match op {
        TextOp::FtsIndexDoc {
            collection,
            surrogate,
            fields,
            provenance,
        } => columnar::fts_index(
            collection.as_str(),
            surrogate.as_u32(),
            fields,
            encode_provenance(provenance),
        ),
        TextOp::FtsDeleteDoc {
            collection,
            surrogate,
            provenance,
        } => columnar::fts_delete(
            collection.as_str(),
            surrogate.map(|s| s.as_u32()),
            encode_provenance(provenance),
        ),

        // Not a replicated write: searches, the config-only analyzer
        // binding, and the node-local index rebuild.
        TextOp::Search { .. }
        | TextOp::BM25ScoreScan { .. }
        | TextOp::PhraseSearch { .. }
        | TextOp::HybridSearch { .. }
        | TextOp::HybridSearchTriple { .. }
        | TextOp::SetTextConfig { .. }
        | TextOp::RebuildIndex { .. } => return None,
    })
}

/// Encode a `SpatialOp` write variant into its `ReplicatedWrite` wire shape,
/// or `None` for scans. Fails when the geometry does not encode.
pub(super) fn spatial_write(op: &SpatialOp) -> crate::Result<Option<ReplicatedWrite>> {
    Ok(Some(match op {
        SpatialOp::Insert {
            collection,
            field,
            surrogate,
            geometry,
            provenance,
        } => columnar::spatial_insert(
            collection.as_str(),
            field,
            surrogate.as_u32(),
            geometry,
            encode_provenance(provenance),
        )?,
        SpatialOp::Delete {
            collection,
            field,
            surrogate,
            provenance,
        } => columnar::spatial_delete(
            collection.as_str(),
            field,
            surrogate.map(|s| s.as_u32()),
            encode_provenance(provenance),
        ),

        // Not a write — R-tree index scan.
        SpatialOp::Scan { .. } => return Ok(None),
    }))
}
