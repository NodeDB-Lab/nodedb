// SPDX-License-Identifier: BUSL-1.1

//! The collection a relational, maintenance, or cluster-event operation
//! reads or writes rows of.
//!
//! Each function matches its operation family variant by variant. A variant
//! that reads or writes rows of one named collection reports it.

use nodedb_physical::physical_plan::{ClusterEventOp, MetaOp, QueryOp};

use super::collection::extract_collection;

pub(super) fn query_collection(op: &QueryOp) -> Option<&str> {
    match op {
        QueryOp::Aggregate { collection, .. }
        | QueryOp::PartialAggregate { collection, .. }
        // Scans the named collection like `PartialAggregate`. `collection`
        // stays populated even when `input` is set.
        | QueryOp::PartialAggregateState { collection, .. }
        | QueryOp::FacetCounts { collection, .. }
        | QueryOp::RecursiveScan { collection, .. } => Some(collection.as_str()),
        // A join reports its left side. Callers that need both sides walk
        // the join themselves.
        QueryOp::HashJoin {
            left_collection, ..
        }
        | QueryOp::NestedLoopJoin {
            left_collection, ..
        }
        | QueryOp::SortMergeJoin {
            left_collection, ..
        } => Some(left_collection.as_str()),
        // A lateral join reports its outer side, as a join reports its left
        // side. An outer side that names no collection leaves the inner one.
        QueryOp::LateralTopK {
            outer_plan,
            inner_collection,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            inner_collection,
            ..
        } => extract_collection(outer_plan).or(Some(inner_collection.as_str())),
        QueryOp::Exchange(op) => extract_collection(&op.child),
        QueryOp::UnbudgetedScan(inner) => extract_collection(inner),
        QueryOp::PostProcess { input, .. } => extract_collection(input),
        // The first branch that names a collection, the same way a join
        // reports its left side. Callers that need every branch walk the
        // inputs themselves.
        QueryOp::SetOp { inputs, .. } => inputs.iter().find_map(extract_collection),
        // A catalog or constant source: no user collection.
        QueryOp::ProviderScan { .. } => None,
        // These consume rows staged under a shuffle path, not a collection.
        QueryOp::ShuffleJoinConsume { .. } | QueryOp::ShuffleAggregateConsume { .. } => None,
        // A recursive value computes rows from expressions and reads none.
        QueryOp::RecursiveValue { .. } => None,
    }
}

pub(super) fn meta_collection(op: &MetaOp) -> Option<&str> {
    match op {
        // Each reads or rewrites the rows of the named collection.
        MetaOp::ConvertCollection { collection, .. }
        | MetaOp::VerifyHashChain { collection }
        | MetaOp::EnforceTimeseriesRetention { collection, .. }
        | MetaOp::TemporalPurgeEdgeStore { collection, .. }
        | MetaOp::TemporalPurgeDocumentStrict { collection, .. }
        | MetaOp::TemporalPurgeColumnar { collection, .. }
        | MetaOp::TemporalPurgeCrdt { collection, .. }
        | MetaOp::QueryLastValues { collection, .. }
        | MetaOp::QueryLastValue { collection, .. }
        | MetaOp::RebuildIndex { collection, .. } => Some(collection.as_str()),
        // A sync refusal moves the stream mark of the named collection.
        MetaOp::SyncRefuse { collection, .. } => Some(collection.as_str()),
        // The staged plan is the write verbatim.
        MetaOp::StageWrite { plan, .. } => extract_collection(plan),
        MetaOp::ClassifyStagedWrite { op, .. } => super::collection_rows::document_collection(op),
        MetaOp::StageSourcePage { .. } => None,
        // Node-wide maintenance names no collection.
        MetaOp::WalAppend { .. }
        | MetaOp::Cancel { .. }
        | MetaOp::CreateSnapshot
        | MetaOp::Compact
        | MetaOp::Checkpoint
        | MetaOp::ApplyContinuousAggRetention { .. } => None,
        // These carry several plans or collections. A redo install names
        // its collections through `PhysicalPlan::named_collections`.
        MetaOp::TransactionBatch { .. }
        | MetaOp::CalvinExecuteStatic { .. }
        | MetaOp::CalvinStagePart { .. }
        | MetaOp::CalvinStageFinish { .. }
        | MetaOp::CalvinExecutePassive { .. }
        | MetaOp::CalvinExecuteActive { .. }
        | MetaOp::ResolveTxnPart { .. }
        | MetaOp::ApplyTransactionRedo { .. }
        | MetaOp::RestoreRedo(_) => None,
        // Tenant-wide: every collection of the tenant.
        MetaOp::CreateTenantSnapshot { .. }
        | MetaOp::RestoreTenantSnapshot { .. }
        | MetaOp::PurgeTenant { .. } => None,
        // Every collection homed on vShards this node left, in every tenant.
        MetaOp::PurgeDepartedVShards { .. } => None,
        // Every collection's history on the core, in every tenant.
        MetaOp::PurgeVersionsBelow { .. } => None,
        // Every KV collection's due expiries on the core, in every tenant.
        MetaOp::KvDueExpiries { .. } => None,
        // Every collection of the tenant on the core.
        MetaOp::ListTenantCollections { .. } => None,
        // Every graph CSR on the core, in every tenant.
        MetaOp::RefreshGraphCount { .. } => None,
        // Every collection's stored bytes on the core, in every tenant.
        MetaOp::QueryStorageBytes { .. } => None,
        // The continuous-aggregate registry: no row is read or written.
        MetaOp::RegisterContinuousAggregate { .. }
        | MetaOp::InstallAggregateImage { .. }
        | MetaOp::UnregisterContinuousAggregate { .. }
        | MetaOp::ListContinuousAggregates
        | MetaOp::ContinuousAggregatesRegistered
        | MetaOp::AwaitContinuousAggregateRefresh { .. }
        | MetaOp::QueryAggregateWatermark { .. } => None,
        // `name` is a bare catalog name, not a qualified collection.
        MetaOp::UnregisterCollection { .. }
        | MetaOp::UnregisterMaterializedView { .. }
        | MetaOp::QueryCollectionSize { .. } => None,
        // `array_id` is the retention registry's array key, not a qualified
        // collection. `AlterArray` changes array config and no cell.
        MetaOp::TemporalPurgeArray { .. } | MetaOp::AlterArray { .. } => None,
        // The tenant synonym registry: no collection.
        MetaOp::PutSynonymGroup { .. } | MetaOp::DeleteSynonymGroup { .. } => None,
        // The catalog-wide user-defined CRS set: no collection.
        MetaOp::SetCustomCrsSet { .. } => None,
        // Transaction control names no collection.
        MetaOp::DropTxnOverlay { .. }
        | MetaOp::MarkSavepoint { .. }
        | MetaOp::RollbackToSavepoint { .. }
        | MetaOp::CalvinDrop { .. }
        | MetaOp::CalvinResolve { .. }
        | MetaOp::ReadRedoStreamPage { .. } => None,
    }
}

pub(super) fn cluster_event_collection(op: &ClusterEventOp) -> Option<&str> {
    match op {
        // A change-stream consumer reads a stream, not a collection.
        ClusterEventOp::ConsumeStream { .. } => None,
        // Surrogate binds can span several collections.
        ClusterEventOp::SurrogateBinds { .. } => None,
        // Tenant-wide or cluster bookkeeping.
        ClusterEventOp::TenantWriteMarks { .. }
        | ClusterEventOp::MetadataApplied { .. }
        | ClusterEventOp::SurrogateHolders { .. } => None,
    }
}

#[cfg(test)]
#[path = "collection_meta_tests.rs"]
mod tests;
