// SPDX-License-Identifier: BUSL-1.1

//! Physical-plan target-engine classification for Gate 1 memory pressure checks.

use nodedb_mem::EngineId;
use nodedb_physical::physical_plan::{
    ArrayOp, ClusterArrayOp, ColumnarOp, CrdtOp, DocumentOp, DocumentResolvedMutation, GraphOp,
    KvOp, KvResolvedMutation, MetaOp, PhysicalPlan, VectorOp, VectorResolvedMutation,
};
use nodedb_types::{DatabaseId, TenantId};

use crate::control::state::SharedState;

use super::check::{
    push_columnar_collection_engines, push_crdt_collection_engines, push_doc_collection_engines,
    push_unique,
};

pub(super) fn plan_pressure_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    plan: &PhysicalPlan,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    match plan {
        PhysicalPlan::Document(op) => {
            doc_plan_pressure_engines(state, database_id, tenant_id, op, out)?;
        }
        PhysicalPlan::Kv(op) => kv_plan_pressure_engines(op, out),
        PhysicalPlan::Columnar(op) => {
            columnar_plan_pressure_engines(state, database_id, tenant_id, op, out)?;
        }
        PhysicalPlan::Timeseries(op) => {
            if matches!(
                op,
                nodedb_physical::physical_plan::TimeseriesOp::Ingest { .. }
            ) {
                push_unique(out, EngineId::Timeseries);
            }
        }
        PhysicalPlan::Spatial(op) => {
            if matches!(op, nodedb_physical::physical_plan::SpatialOp::Insert { .. }) {
                push_unique(out, EngineId::Spatial);
            }
        }
        PhysicalPlan::Vector(op) => vector_plan_pressure_engines(op, out),
        PhysicalPlan::Graph(op) => {
            if matches!(op, GraphOp::EdgePut { .. } | GraphOp::EdgePutBatch { .. }) {
                push_unique(out, EngineId::Graph);
            }
        }
        PhysicalPlan::Text(op) => {
            if matches!(
                op,
                nodedb_physical::physical_plan::TextOp::FtsIndexDoc { .. }
            ) {
                push_unique(out, EngineId::Fts);
            }
        }
        PhysicalPlan::Crdt(op) => {
            crdt_plan_pressure_engines(state, database_id, tenant_id, op, out)?;
        }
        PhysicalPlan::Array(op) => {
            if matches!(op, ArrayOp::Put { .. }) {
                push_unique(out, EngineId::Array);
            }
        }
        PhysicalPlan::ClusterArray(op) => {
            if matches!(op, ClusterArrayOp::Put { .. }) {
                push_unique(out, EngineId::Array);
            }
        }
        PhysicalPlan::Meta(
            MetaOp::TransactionBatch { plans, .. } | MetaOp::ResolveTxnPart { plans, .. },
        ) => {
            for sub in plans {
                plan_pressure_engines(state, database_id, tenant_id, sub, out)?;
            }
        }
        PhysicalPlan::Meta(_) | PhysicalPlan::Query(_) | PhysicalPlan::ClusterEvent(_) => {}
    }
    Ok(())
}

fn doc_plan_pressure_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    op: &DocumentOp,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    match op {
        DocumentOp::PointPut { collection, .. }
        | DocumentOp::PointInsert { collection, .. }
        | DocumentOp::PointUpdate { collection, .. }
        | DocumentOp::BatchInsert { collection, .. }
        | DocumentOp::BulkUpdate { collection, .. }
        | DocumentOp::Upsert { collection, .. }
        | DocumentOp::BatchUpsert { collection, .. }
        | DocumentOp::BackfillIndex { collection, .. }
        | DocumentOp::ApplyBalanceDelta { collection, .. } => {
            push_doc_collection_engines(state, database_id, tenant_id, collection.as_str(), out)?;
        }
        DocumentOp::UpdateFromJoin {
            target_collection, ..
        }
        | DocumentOp::Merge {
            target_collection, ..
        }
        | DocumentOp::InsertSelect {
            target_collection, ..
        } => {
            push_doc_collection_engines(
                state,
                database_id,
                tenant_id,
                target_collection.as_str(),
                out,
            )?;
        }
        DocumentOp::ResolvedWrite { mutations, .. } => {
            for mutation in mutations {
                if let DocumentResolvedMutation::Put { collection, .. } = mutation {
                    push_doc_collection_engines(
                        state,
                        database_id,
                        tenant_id,
                        collection.as_str(),
                        out,
                    )?;
                }
            }
        }
        DocumentOp::ResolveWrite(inner) => {
            doc_plan_pressure_engines(state, database_id, tenant_id, inner, out)?;
        }
        DocumentOp::PointDelete { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::MaterializeScan { .. } => {}
    }
    Ok(())
}

fn kv_plan_pressure_engines(op: &KvOp, out: &mut Vec<EngineId>) {
    match op {
        KvOp::Put { .. }
        | KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. }
        | KvOp::InsertOnConflictUpdate { .. }
        | KvOp::BatchPut { .. }
        | KvOp::FieldSet { .. }
        | KvOp::Incr { .. }
        | KvOp::IncrFloat { .. }
        | KvOp::Cas { .. }
        | KvOp::GetSet { .. }
        | KvOp::Transfer { .. }
        | KvOp::TransferItem { .. }
        | KvOp::PredicateUpdate { .. } => push_unique(out, EngineId::Kv),
        KvOp::ResolvedWrite { mutations, .. } => {
            if mutations.iter().any(|m| {
                matches!(
                    m,
                    KvResolvedMutation::Put { .. } | KvResolvedMutation::Rewrite { .. }
                )
            }) {
                push_unique(out, EngineId::Kv);
            }
        }
        KvOp::ResolveWrite(inner) => kv_plan_pressure_engines(inner, out),
        KvOp::Delete { .. }
        | KvOp::PredicateDelete { .. }
        | KvOp::Truncate { .. }
        | KvOp::Expire { .. }
        | KvOp::Persist { .. }
        | KvOp::DropIndex { .. }
        | KvOp::DropSortedIndex { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::Get { .. }
        | KvOp::Scan { .. }
        | KvOp::GetTtl { .. }
        | KvOp::BatchGet { .. }
        | KvOp::FieldGet { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. }
        | KvOp::MaterializeScan { .. } => {}
    }
}

fn columnar_plan_pressure_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    op: &ColumnarOp,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    match op {
        ColumnarOp::Insert { collection, .. }
        | ColumnarOp::Update { collection, .. }
        | ColumnarOp::ResolvedUpdate { collection, .. } => {
            push_columnar_collection_engines(
                state,
                database_id,
                tenant_id,
                collection.as_str(),
                out,
            )?;
        }
        ColumnarOp::ResolveDml {
            collection,
            is_update: true,
            ..
        } => {
            push_columnar_collection_engines(
                state,
                database_id,
                tenant_id,
                collection.as_str(),
                out,
            )?;
        }
        ColumnarOp::Delete { .. }
        | ColumnarOp::ResolvedDelete { .. }
        | ColumnarOp::ResolveDml {
            is_update: false, ..
        }
        | ColumnarOp::Truncate { .. }
        | ColumnarOp::Scan { .. }
        | ColumnarOp::MaterializeScan { .. } => {}
    }
    Ok(())
}

fn vector_plan_pressure_engines(op: &VectorOp, out: &mut Vec<EngineId>) {
    match op {
        VectorOp::Insert { .. }
        | VectorOp::BatchInsert { .. }
        | VectorOp::SparseInsert { .. }
        | VectorOp::MultiVectorInsert { .. }
        | VectorOp::DirectUpsert { .. }
        | VectorOp::DirectInsert { .. }
        | VectorOp::DirectInsertIfAbsent { .. }
        | VectorOp::DirectBatchWrite { .. }
        | VectorOp::DirectUpdate { .. } => push_unique(out, EngineId::Vector),
        VectorOp::ResolvedDirectWrite { mutations, .. } => {
            if mutations
                .iter()
                .any(|m| !matches!(m, VectorResolvedMutation::Delete { .. }))
            {
                push_unique(out, EngineId::Vector);
            }
        }
        VectorOp::ResolveDirectWrite(inner) => vector_plan_pressure_engines(inner, out),
        VectorOp::Delete { .. }
        | VectorOp::DeleteBySurrogate { .. }
        | VectorOp::SparseDelete { .. }
        | VectorOp::MultiVectorDelete { .. }
        | VectorOp::DirectDelete { .. }
        | VectorOp::DirectTruncate { .. }
        | VectorOp::DropIndex { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. }
        | VectorOp::SetParams { .. }
        | VectorOp::Search { .. }
        | VectorOp::MultiSearch { .. }
        | VectorOp::QueryStats { .. }
        | VectorOp::SparseSearch { .. }
        | VectorOp::MultiVectorScoreSearch { .. } => {}
    }
}

fn crdt_plan_pressure_engines(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    op: &CrdtOp,
    out: &mut Vec<EngineId>,
) -> crate::Result<()> {
    match op {
        CrdtOp::Apply { collection, .. }
        | CrdtOp::ApplyAuthenticated { collection, .. }
        | CrdtOp::ImportSnapshot { collection, .. }
        | CrdtOp::ListInsert { collection, .. }
        | CrdtOp::DocUpsert { collection, .. } => {
            push_crdt_collection_engines(state, database_id, tenant_id, collection.as_str(), out)?;
        }
        CrdtOp::ListDelete { .. }
        | CrdtOp::ListMove { .. }
        | CrdtOp::DocDelete { .. }
        | CrdtOp::DocDeleteMany { .. }
        | CrdtOp::DocTruncate { .. }
        | CrdtOp::SetPolicy { .. }
        | CrdtOp::GetPolicy { .. }
        | CrdtOp::SetConstraints { .. }
        | CrdtOp::DropConstraints { .. }
        | CrdtOp::ReadConstraints { .. }
        | CrdtOp::Read { .. }
        | CrdtOp::ReadAtVersion { .. }
        | CrdtOp::GetVersionVector { .. }
        | CrdtOp::ExportDelta { .. }
        | CrdtOp::RestoreToVersion { .. }
        | CrdtOp::CompactAtVersion { .. }
        | CrdtOp::PreviewApply { .. }
        | CrdtOp::BuildMergeDelta { .. } => {}
    }
    Ok(())
}
