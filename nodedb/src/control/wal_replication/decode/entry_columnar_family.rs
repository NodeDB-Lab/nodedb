// SPDX-License-Identifier: BUSL-1.1

//! Grouped decode arm for `ReplicatedWrite` variants that produce
//! `PhysicalPlan::Columnar` / `Timeseries` / `Text` / `Spatial` — the
//! columnar-storage-family engines plus their overlay sync engines (FTS,
//! spatial). The sync-engine ingest/index arms delegate to
//! [`super::super::decode_sync_engines`]; the columnar predicate-DML arm
//! delegates to [`super::columnar`].
//!
//! Delegated from `decode/entry.rs`'s single grouped match arm. Every
//! collection name decodes under the database in [`DecodeCtx`]. `write` is
//! guaranteed by the caller to already be one of these variants — see
//! `entry_document::decode_arm` for the trailing-arm contract.

use super::super::decode_sync_engines;
use super::super::decode_sync_engines::ColumnarIngestWire;
use super::super::types::ReplicatedWrite;
use super::columnar;
use super::ctx::DecodeCtx;
use crate::bridge::envelope::PhysicalPlan;

pub(super) fn decode_arm(ctx: &DecodeCtx, write: &ReplicatedWrite) -> crate::Result<PhysicalPlan> {
    let database_id = ctx.database_id;
    match write {
        ReplicatedWrite::ColumnarIngest {
            collection,
            payload,
            schema_bytes,
            surrogates,
            provenance,
            format,
            intent,
            on_conflict_updates,
            restored_versions,
            returning,
            rls_filters,
            rls_write_check,
        } => decode_sync_engines::columnar_ingest(
            database_id,
            ColumnarIngestWire {
                collection,
                payload,
                format,
                intent: *intent,
                on_conflict_updates,
                schema_bytes,
                surrogates,
                restored_versions,
                prov_bytes: provenance,
                returning_bytes: returning,
                rls_filters,
                rls_write_check,
            },
        ),
        ReplicatedWrite::TimeseriesIngest {
            collection,
            payload,
            format,
            surrogates,
            // Carried as the entry's `resolved_now_ms` (see `decode::entry`).
            default_timestamp_ms: _,
            provenance,
            returning,
            rls_filters,
        } => decode_sync_engines::timeseries_ingest(
            database_id,
            decode_sync_engines::TimeseriesIngestWire {
                collection,
                payload,
                format,
                surrogates,
                provenance,
                returning,
                rls_filters,
            },
        ),
        ReplicatedWrite::FtsIndex {
            collection,
            surrogate,
            fields,
            provenance,
        } => {
            decode_sync_engines::fts_index(database_id, collection, *surrogate, fields, provenance)
        }
        ReplicatedWrite::FtsDelete {
            collection,
            surrogate,
            provenance,
        } => decode_sync_engines::fts_delete(database_id, collection, *surrogate, provenance),
        ReplicatedWrite::SpatialInsert {
            collection,
            field,
            surrogate,
            geometry_bytes,
            provenance,
        } => decode_sync_engines::spatial_insert(
            database_id,
            collection,
            field,
            *surrogate,
            geometry_bytes,
            provenance,
        ),
        ReplicatedWrite::SpatialDelete {
            collection,
            field,
            surrogate,
            provenance,
        } => decode_sync_engines::spatial_delete(
            database_id,
            collection,
            field,
            *surrogate,
            provenance,
        ),
        ReplicatedWrite::ColumnarBulkDml {
            collection,
            filters,
            is_update,
            updates,
            returning,
            rls_filters,
        } => columnar::bulk_dml(
            database_id,
            columnar::ColumnarBulkDmlWire {
                collection,
                filters,
                is_update: *is_update,
                updates,
                returning: decode_sync_engines::decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::ColumnarBulkDmlResolved {
            collection,
            is_update,
            rows,
            provenance,
            returning,
            rls_filters,
        } => columnar::bulk_dml_resolved(
            database_id,
            columnar::ColumnarBulkDmlResolvedWire {
                collection,
                is_update: *is_update,
                rows,
                expected_versions: &[],
                provenance: decode_sync_engines::decode_provenance(provenance)?,
                returning: decode_sync_engines::decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::ColumnarBulkDmlResolvedChecked {
            collection,
            is_update,
            rows,
            expected_versions,
            provenance,
            returning,
            rls_filters,
        } => columnar::bulk_dml_resolved(
            database_id,
            columnar::ColumnarBulkDmlResolvedWire {
                collection,
                is_update: *is_update,
                rows,
                expected_versions,
                provenance: decode_sync_engines::decode_provenance(provenance)?,
                returning: decode_sync_engines::decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::ColumnarTruncate {
            collection,
            restart_identity,
            erase_history,
            provenance,
        } => columnar::truncate(
            database_id,
            collection,
            *restart_identity,
            *erase_history,
            decode_sync_engines::decode_provenance(provenance)?,
        ),
        ReplicatedWrite::TimeseriesTruncate {
            collection,
            restart_identity,
        } => columnar::timeseries_truncate(database_id, collection, *restart_identity),
        ReplicatedWrite::TimeseriesAggregateRefresh { collection, cut } => {
            columnar::timeseries_aggregate_refresh(database_id, collection, cut.clone())
        }
        _ => Err(crate::Error::Internal {
            detail: "entry_columnar_family::decode_arm called with a non-columnar-family \
                ReplicatedWrite variant (dispatch bug in decode/entry.rs's grouped \
                columnar-family match arm)"
                .into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use crate::control::wal_replication::decode;
    use crate::types::{DatabaseId, TenantId, VShardId};
    use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
    use nodedb_types::QualifiedCollection;

    #[test]
    fn a_replicated_timeseries_ingest_carries_the_proposers_instant() {
        let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
            payload: b"resolved rows".to_vec(),
            // A proposal carries resolved rows; the encoder does not read them.
            format: crate::engine::timeseries::resolved_ingest::RESOLVED_INGEST_FORMAT.to_string(),
            wal_lsn: None,
            surrogates: Vec::new(),
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: Vec::new(),
        });
        let before = crate::engine::kv::current_ms();
        let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(&plan)
            .expect("decide");
        let entry = crate::control::wal_replication::encode::to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &write,
        )
        .expect("encode")
        .expect("a timeseries ingest replicates");
        let after = crate::engine::kv::current_ms();

        let bytes = entry.to_bytes();
        let (_, _, _, resolved_now_ms) = decode::decode_replicated_entry(&bytes)
            .expect("decode")
            .expect("an entry");
        let instant = resolved_now_ms.expect("the ingest carries an instant");
        assert!((before..=after).contains(&instant));
        // Every replica decodes the same bytes, so every replica stamps alike.
        let (_, _, _, again) = decode::decode_replicated_entry(&bytes)
            .expect("decode")
            .expect("an entry");
        assert_eq!(again, Some(instant));

        // A leader-stamped entry stamps the batch with the millisecond of the
        // leader's ordinal, the clock a pinned cut folds into.
        let mut stamped = entry;
        stamped.system_ordinal = 1_800_000_000_123 * nodedb_types::NANOS_PER_MS + 42;
        let (_, _, _, leader_ms) = decode::decode_replicated_entry(&stamped.to_bytes())
            .expect("decode")
            .expect("an entry");
        assert_eq!(leader_ms, Some(1_800_000_000_123));
    }
}
