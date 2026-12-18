// SPDX-License-Identifier: BUSL-1.1

//! Replicated Raft entry target-engine classification for Gate 1 pressure checks.

use nodedb_mem::EngineId;
use nodedb_physical::physical_plan::VectorResolvedMutation;
use nodedb_types::{DatabaseId, TenantId};

use crate::control::state::SharedState;
use crate::control::wal_replication::types::{
    DocumentResolvedMutationWire, KvResolvedMutationWire,
};
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};
use crate::event::EventSource;

use super::check::{
    is_cataloged_array, push_columnar_collection_engines, push_crdt_collection_engines,
    push_doc_collection_engines, push_unique, source_is_gated,
};

pub(super) fn entry_pressure_engines(
    state: &SharedState,
    entry: &ReplicatedEntry,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    let database_id = DatabaseId::new(entry.database_id);
    let tenant_id = TenantId::new(entry.tenant_id);
    match &entry.write {
        ReplicatedWrite::TransactionRedo {
            calvin: Some(_), ..
        }
        | ReplicatedWrite::TransactionRedo {
            adds_storage: false,
            ..
        } => {}
        ReplicatedWrite::TransactionRedo {
            calvin: None,
            adds_storage: true,
            collections,
            event_source,
            ..
        } => {
            if !source_is_gated(EventSource::from(*event_source)) {
                return Ok(());
            }
            for collection in collections {
                let set = state.config_pins.collection_engines(
                    state.credentials.catalog(),
                    database_id,
                    tenant_id,
                    collection,
                )?;
                if set.primary_engine.is_some() || set.doc_engine.is_some() {
                    set.push_known_engines(out);
                } else if is_cataloged_array(state, database_id, tenant_id, collection) {
                    push_unique(out, EngineId::Array);
                } else {
                    push_unique(out, EngineId::DocumentSchemaless);
                }
            }
        }
        ReplicatedWrite::PointPut { collection, .. }
        | ReplicatedWrite::PointPutIfVersion { collection, .. }
        | ReplicatedWrite::PointInsert { collection, .. }
        | ReplicatedWrite::PointUpdate { collection, .. }
        | ReplicatedWrite::DocUpsert { collection, .. }
        | ReplicatedWrite::DocBatchUpsert { collection, .. }
        | ReplicatedWrite::DocBatchInsert { collection, .. }
        | ReplicatedWrite::DocIndexBuild { collection, .. }
        | ReplicatedWrite::ApplyBalanceDelta { collection, .. }
        | ReplicatedWrite::MergeApply {
            target_collection: collection,
            ..
        }
        | ReplicatedWrite::UpdateFromJoinApply {
            target_collection: collection,
            ..
        }
        | ReplicatedWrite::BulkDml {
            collection,
            is_update: true,
            ..
        } => {
            push_doc_collection_engines(state, database_id, tenant_id, collection, out)?;
        }
        ReplicatedWrite::DocumentResolvedWrite { mutations, .. } => {
            for mutation in mutations {
                if let DocumentResolvedMutationWire::Put { collection, .. } = mutation {
                    push_doc_collection_engines(state, database_id, tenant_id, collection, out)?;
                }
            }
        }
        ReplicatedWrite::KvPut { .. }
        | ReplicatedWrite::KvInsert { .. }
        | ReplicatedWrite::KvInsertOnConflictUpdate { .. }
        | ReplicatedWrite::KvBatchPut { .. }
        | ReplicatedWrite::KvBatchPutEntryTtls { .. }
        | ReplicatedWrite::KvFieldSet { .. }
        | ReplicatedWrite::KvIncr { .. }
        | ReplicatedWrite::KvIncrFloat { .. }
        | ReplicatedWrite::KvCas { .. }
        | ReplicatedWrite::KvGetSet { .. }
        | ReplicatedWrite::KvTransfer { .. }
        | ReplicatedWrite::KvTransferItem { .. } => push_unique(out, EngineId::Kv),
        ReplicatedWrite::KvResolvedWrite { mutations, .. } => {
            if mutations.iter().any(|m| {
                matches!(
                    m,
                    KvResolvedMutationWire::Put { .. } | KvResolvedMutationWire::Rewrite { .. }
                )
            }) {
                push_unique(out, EngineId::Kv);
            }
        }
        ReplicatedWrite::ColumnarIngest { collection, .. }
        | ReplicatedWrite::ColumnarBulkDml {
            collection,
            is_update: true,
            ..
        }
        | ReplicatedWrite::ColumnarBulkDmlResolved {
            collection,
            is_update: true,
            ..
        }
        | ReplicatedWrite::ColumnarBulkDmlResolvedChecked {
            collection,
            is_update: true,
            ..
        } => {
            push_columnar_collection_engines(state, database_id, tenant_id, collection, out)?;
        }
        ReplicatedWrite::TimeseriesIngest { .. } => push_unique(out, EngineId::Timeseries),
        ReplicatedWrite::FtsIndex { .. } => push_unique(out, EngineId::Fts),
        ReplicatedWrite::SpatialInsert { .. } => push_unique(out, EngineId::Spatial),
        ReplicatedWrite::VectorInsert { .. }
        | ReplicatedWrite::VectorBatchInsert { .. }
        | ReplicatedWrite::SparseInsert { .. }
        | ReplicatedWrite::MultiVectorInsert { .. }
        | ReplicatedWrite::DirectUpsert { .. }
        | ReplicatedWrite::VectorDirectUpdate { .. } => push_unique(out, EngineId::Vector),
        ReplicatedWrite::VectorResolvedDirectWrite { mutations, .. } => {
            if mutations
                .iter()
                .any(|m| !matches!(m, VectorResolvedMutation::Delete { .. }))
            {
                push_unique(out, EngineId::Vector);
            }
        }
        ReplicatedWrite::EdgePut { .. } | ReplicatedWrite::EdgePutBatch { .. } => {
            push_unique(out, EngineId::Graph);
        }
        ReplicatedWrite::CrdtApply { collection, .. }
        | ReplicatedWrite::CrdtApplyFenced { collection, .. }
        | ReplicatedWrite::CrdtApplyAuthenticated {
            collection,
            interval_only: false,
            ..
        }
        | ReplicatedWrite::CrdtImportCollection { collection, .. }
        | ReplicatedWrite::CrdtListInsert { collection, .. }
        | ReplicatedWrite::CrdtDocUpsert { collection, .. } => {
            push_crdt_collection_engines(state, database_id, tenant_id, collection, out)?;
        }
        ReplicatedWrite::ArrayOp {
            cell_surrogate: Some(_),
            ..
        }
        | ReplicatedWrite::ArrayCellPut { .. } => push_unique(out, EngineId::Array),

        // Exempt: deletes, truncates, drops, purges, conversions, expires, bookkeeping.
        ReplicatedWrite::PointDelete { .. }
        | ReplicatedWrite::BulkDml {
            is_update: false, ..
        }
        | ReplicatedWrite::ColumnarBulkDml {
            is_update: false, ..
        }
        | ReplicatedWrite::ColumnarBulkDmlResolved {
            is_update: false, ..
        }
        | ReplicatedWrite::ColumnarBulkDmlResolvedChecked {
            is_update: false, ..
        }
        | ReplicatedWrite::VectorDelete { .. }
        | ReplicatedWrite::SparseDelete { .. }
        | ReplicatedWrite::MultiVectorDelete { .. }
        | ReplicatedWrite::DeleteBySurrogate { .. }
        | ReplicatedWrite::FtsDelete { .. }
        | ReplicatedWrite::SpatialDelete { .. }
        | ReplicatedWrite::EdgeDelete { .. }
        | ReplicatedWrite::RemoveNodeLabels { .. }
        | ReplicatedWrite::EdgeDeleteBatch { .. }
        | ReplicatedWrite::KvDelete { .. }
        | ReplicatedWrite::KvExpire { .. }
        | ReplicatedWrite::KvPersist { .. }
        | ReplicatedWrite::KvDropIndex { .. }
        | ReplicatedWrite::KvDropSortedIndex { .. }
        | ReplicatedWrite::KvTruncate { .. }
        | ReplicatedWrite::DocTruncate { .. }
        | ReplicatedWrite::DocIndexRetire { .. }
        | ReplicatedWrite::CrdtListDelete { .. }
        | ReplicatedWrite::CrdtListMove { .. }
        | ReplicatedWrite::CrdtDocDelete { .. }
        | ReplicatedWrite::CrdtDocDeleteMany { .. }
        | ReplicatedWrite::CrdtDocTruncate { .. }
        | ReplicatedWrite::CrdtApplyAuthenticated {
            interval_only: true,
            ..
        }
        | ReplicatedWrite::ColumnarTruncate { .. }
        | ReplicatedWrite::TimeseriesTruncate { .. }
        | ReplicatedWrite::VectorDirectDelete { .. }
        | ReplicatedWrite::VectorDirectTruncate { .. }
        | ReplicatedWrite::DropVectorIndex { .. }
        | ReplicatedWrite::ArrayOp {
            cell_surrogate: None,
            ..
        }
        | ReplicatedWrite::ArrayCellDelete { .. }
        | ReplicatedWrite::TenantPurge { .. }
        | ReplicatedWrite::CollectionConvert { .. }
        | ReplicatedWrite::RetentionDrop { .. }
        | ReplicatedWrite::SetVectorParams { .. }
        | ReplicatedWrite::SetNodeLabels { .. }
        | ReplicatedWrite::KvRegisterSortedIndex { .. }
        | ReplicatedWrite::KvRegisterIndex { .. }
        | ReplicatedWrite::ArraySchema { .. }
        | ReplicatedWrite::ConstraintChange { .. }
        | ReplicatedWrite::CutBarrier { .. }
        | ReplicatedWrite::TopicPublish { .. }
        | ReplicatedWrite::SurrogateBind { .. }
        | ReplicatedWrite::CalvinReadResult { .. }
        | ReplicatedWrite::CalvinReadTimeout { .. }
        | ReplicatedWrite::CalvinFrozenReply { .. }
        | ReplicatedWrite::CalvinSequenceEffects { .. }
        | ReplicatedWrite::MirrorSeal { .. }
        | ReplicatedWrite::TimeseriesAggregateImage { .. }
        | ReplicatedWrite::TimeseriesAggregateRefresh { .. }
        | ReplicatedWrite::RedoChunk { .. }
        | ReplicatedWrite::RedoAbandon { .. }
        | ReplicatedWrite::SyncRefuse { .. } => {}
    }
    Ok(())
}
