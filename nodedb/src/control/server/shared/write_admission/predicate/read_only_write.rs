// SPDX-License-Identifier: BUSL-1.1

//! Exhaustive write-classification of [`PhysicalPlan`] for `READ ONLY`
//! transaction enforcement (`SQLSTATE 25006`).
//!
//! Unlike [`super::plan_is_write`] (which excludes DDL/alter/admin ops and
//! transaction staging ops), every statement that mutates user data, schema,
//! indexes, catalog state, or storage state returns `Some(<command>)`.

#![deny(clippy::wildcard_enum_match_arm)]

use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::{
    ArrayOp, ClusterArrayOp, ColumnarOp, CrdtOp, DocumentOp, GraphOp, KvOp, MetaOp,
    PartitionsAction, QueryOp, SpatialOp, TextOp, TimeseriesOp, VectorOp,
};

/// Return the SQL/command verb if `plan` mutates database, schema, or index
/// state (disallowed in a `READ ONLY` transaction).
pub fn plan_write_command(plan: &PhysicalPlan) -> Option<&'static str> {
    match plan {
        PhysicalPlan::Document(op) => match op {
            DocumentOp::PointGet { .. }
            | DocumentOp::RangeScan { .. }
            | DocumentOp::Scan { .. }
            | DocumentOp::IndexLookup { .. }
            | DocumentOp::IndexedFetch { .. }
            | DocumentOp::EstimateCount { .. }
            | DocumentOp::MaterializeScan { .. } => None,

            DocumentOp::ResolveWrite(_) => Some("UPDATE"),
            DocumentOp::PointPut { .. }
            | DocumentOp::PointInsert { .. }
            | DocumentOp::BatchInsert { .. }
            | DocumentOp::InsertSelect { .. } => Some("INSERT"),
            DocumentOp::Upsert { .. } | DocumentOp::BatchUpsert { .. } => Some("UPSERT"),
            DocumentOp::PointUpdate { .. }
            | DocumentOp::BulkUpdate { .. }
            | DocumentOp::UpdateFromJoin { .. }
            | DocumentOp::ApplyBalanceDelta { .. }
            | DocumentOp::ResolvedWrite { .. } => Some("UPDATE"),
            DocumentOp::PointDelete { .. } | DocumentOp::BulkDelete { .. } => Some("DELETE"),
            DocumentOp::Truncate { .. } => Some("TRUNCATE"),
            DocumentOp::Merge { .. } => Some("MERGE"),
            DocumentOp::Register { .. } | DocumentOp::RegisterBatch(_) => Some("CREATE COLLECTION"),
            DocumentOp::DropIndex { .. } => Some("DROP INDEX"),
            DocumentOp::BackfillIndex { .. } => Some("CREATE INDEX"),
        },

        PhysicalPlan::Kv(op) => match op {
            KvOp::Get { .. }
            | KvOp::GetTtl { .. }
            | KvOp::Scan { .. }
            | KvOp::MaterializeScan { .. }
            | KvOp::BatchGet { .. }
            | KvOp::FieldGet { .. }
            | KvOp::SortedIndexRank { .. }
            | KvOp::SortedIndexTopK { .. }
            | KvOp::SortedIndexRange { .. }
            | KvOp::SortedIndexCount { .. }
            | KvOp::SortedIndexScore { .. }
            | KvOp::SortedIndexTxnRead { .. } => None,

            KvOp::ResolveWrite(_) => Some("UPDATE"),
            KvOp::Put { .. }
            | KvOp::Insert { .. }
            | KvOp::InsertIfAbsent { .. }
            | KvOp::InsertOnConflictUpdate { .. }
            | KvOp::BatchPut { .. } => Some("INSERT"),
            KvOp::Delete { .. } | KvOp::PredicateDelete { .. } => Some("DELETE"),
            KvOp::Truncate { .. } => Some("TRUNCATE"),
            KvOp::Expire { .. }
            | KvOp::Persist { .. }
            | KvOp::FieldSet { .. }
            | KvOp::Incr { .. }
            | KvOp::IncrFloat { .. }
            | KvOp::Cas { .. }
            | KvOp::GetSet { .. }
            | KvOp::Transfer { .. }
            | KvOp::TransferItem { .. }
            | KvOp::ResolvedWrite { .. }
            | KvOp::PredicateUpdate { .. } => Some("UPDATE"),
            KvOp::RegisterIndex { .. } | KvOp::RegisterSortedIndex { .. } => Some("CREATE INDEX"),
            KvOp::DropIndex { .. } | KvOp::DropSortedIndex { .. } => Some("DROP INDEX"),
        },

        PhysicalPlan::Columnar(op) => match op {
            ColumnarOp::Scan { .. } | ColumnarOp::MaterializeScan { .. } => None,
            ColumnarOp::Insert { .. } => Some("INSERT"),
            ColumnarOp::Update { .. }
            | ColumnarOp::ResolvedUpdate { .. }
            | ColumnarOp::ResolveDml { .. } => Some("UPDATE"),
            ColumnarOp::Delete { .. } | ColumnarOp::ResolvedDelete { .. } => Some("DELETE"),
            ColumnarOp::Truncate { .. } => Some("TRUNCATE"),
        },

        PhysicalPlan::Timeseries(op) => match op {
            TimeseriesOp::Scan { .. } | TimeseriesOp::ReadAggregate { .. } => None,
            TimeseriesOp::Partitions { action, .. } => match action {
                PartitionsAction::List => None,
                PartitionsAction::Rewrite => Some("REWRITE PARTITIONS"),
            },
            TimeseriesOp::Ingest { .. } | TimeseriesOp::ResolveIngest(_) => Some("INSERT"),
            TimeseriesOp::Truncate { .. } => Some("TRUNCATE"),
            TimeseriesOp::RefreshAggregate { .. } => Some("REFRESH CONTINUOUS AGGREGATE"),
        },

        PhysicalPlan::Spatial(op) => match op {
            SpatialOp::Scan { .. } => None,
            SpatialOp::Insert { .. } => Some("INSERT"),
            SpatialOp::Delete { .. } => Some("DELETE"),
        },

        PhysicalPlan::Text(op) => match op {
            TextOp::Search { .. }
            | TextOp::BM25ScoreScan { .. }
            | TextOp::HybridSearch { .. }
            | TextOp::HybridSearchTriple { .. }
            | TextOp::PhraseSearch { .. } => None,
            TextOp::FtsIndexDoc { .. } => Some("INSERT"),
            TextOp::FtsDeleteDoc { .. } => Some("DELETE"),
            TextOp::SetTextConfig { .. } | TextOp::RebuildIndex { .. } => Some("ALTER INDEX"),
        },

        PhysicalPlan::Vector(op) => match op {
            VectorOp::Search { .. }
            | VectorOp::MultiSearch { .. }
            | VectorOp::QueryStats { .. }
            | VectorOp::SparseSearch { .. }
            | VectorOp::MultiVectorScoreSearch { .. } => None,

            VectorOp::ResolveDirectWrite(_) => Some("UPDATE"),
            VectorOp::Insert { .. }
            | VectorOp::BatchInsert { .. }
            | VectorOp::SparseInsert { .. }
            | VectorOp::MultiVectorInsert { .. }
            | VectorOp::DirectInsert { .. }
            | VectorOp::DirectInsertIfAbsent { .. }
            | VectorOp::DirectBatchWrite { .. } => Some("INSERT"),
            VectorOp::DirectUpsert { .. } => Some("UPSERT"),
            VectorOp::DirectUpdate { .. } | VectorOp::ResolvedDirectWrite { .. } => Some("UPDATE"),
            VectorOp::Delete { .. }
            | VectorOp::DeleteBySurrogate { .. }
            | VectorOp::SparseDelete { .. }
            | VectorOp::MultiVectorDelete { .. }
            | VectorOp::DirectDelete { .. } => Some("DELETE"),
            VectorOp::DirectTruncate { .. } => Some("TRUNCATE"),
            VectorOp::DropIndex { .. } => Some("DROP INDEX"),
            VectorOp::SetParams { .. }
            | VectorOp::Seal { .. }
            | VectorOp::CompactIndex { .. }
            | VectorOp::Rebuild { .. } => Some("ALTER VECTOR INDEX"),
        },

        PhysicalPlan::Crdt(op) => match op {
            CrdtOp::Read { .. }
            | CrdtOp::PreviewApply { .. }
            | CrdtOp::BuildMergeDelta { .. }
            | CrdtOp::ReadAtVersion { .. }
            | CrdtOp::GetVersionVector { .. }
            | CrdtOp::ReadConstraints { .. }
            | CrdtOp::ExportDelta { .. }
            | CrdtOp::GetPolicy { .. } => None,

            CrdtOp::Apply { .. } | CrdtOp::ApplyAuthenticated { .. } => Some("crdt_apply()"),
            CrdtOp::ImportSnapshot { .. }
            | CrdtOp::RestoreToVersion { .. }
            | CrdtOp::ListInsert { .. }
            | CrdtOp::ListDelete { .. }
            | CrdtOp::ListMove { .. }
            | CrdtOp::DocUpsert { .. } => Some("UPDATE"),
            CrdtOp::DocDelete { .. } | CrdtOp::DocDeleteMany { .. } => Some("DELETE"),
            CrdtOp::DocTruncate { .. } => Some("TRUNCATE"),
            CrdtOp::SetConstraints { .. }
            | CrdtOp::DropConstraints { .. }
            | CrdtOp::SetPolicy { .. }
            | CrdtOp::CompactAtVersion { .. } => Some("ALTER COLLECTION"),
        },

        PhysicalPlan::Graph(op) => match op {
            GraphOp::Hop { .. }
            | GraphOp::Neighbors { .. }
            | GraphOp::NeighborsMulti { .. }
            | GraphOp::Path { .. }
            | GraphOp::Subgraph { .. }
            | GraphOp::RagFusion { .. }
            | GraphOp::Algo { .. }
            | GraphOp::Match { .. }
            | GraphOp::MatchContinuation { .. }
            | GraphOp::MatchVarLenResume { .. }
            | GraphOp::TemporalNeighbors { .. }
            | GraphOp::BspSuperstep(_)
            | GraphOp::WccSuperstep(_)
            | GraphOp::Stats { .. }
            | GraphOp::NodePresenceRead { .. } => None,

            GraphOp::EdgePut { .. } | GraphOp::EdgePutBatch { .. } => Some("GRAPH INSERT EDGE"),
            GraphOp::ResolveEdgeDelete(_)
            | GraphOp::EdgeDelete { .. }
            | GraphOp::EdgeDeleteBatch { .. }
            | GraphOp::NodeEdgeGuard { .. }
            | GraphOp::NodePresenceGuard { .. } => Some("DELETE"),
            GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. } => {
                Some("GRAPH SET LABELS")
            }
            GraphOp::TruncateEdges { .. } => Some("TRUNCATE"),
        },

        PhysicalPlan::Array(op) => match op {
            ArrayOp::Slice { .. }
            | ArrayOp::SurrogateBitmapScan { .. }
            | ArrayOp::Aggregate { .. }
            | ArrayOp::Elementwise { .. } => None,
            ArrayOp::Put { .. } => Some("INSERT INTO ARRAY"),
            ArrayOp::Delete { .. } => Some("DELETE FROM ARRAY"),
            ArrayOp::OpenArray { .. } => Some("CREATE ARRAY"),
            ArrayOp::Flush { .. } => Some("ARRAY_FLUSH"),
            ArrayOp::Compact { .. } => Some("ARRAY_COMPACT"),
            ArrayOp::DropArray { .. } | ArrayOp::PurgeArrayDrop { .. } => Some("DROP ARRAY"),
            ArrayOp::RekeyArray { .. } => Some("ALTER ARRAY"),
        },

        PhysicalPlan::ClusterArray(op) => match op {
            ClusterArrayOp::Slice { .. }
            | ClusterArrayOp::Agg { .. }
            | ClusterArrayOp::Elementwise { .. } => None,
            ClusterArrayOp::Put { .. } => Some("INSERT INTO ARRAY"),
            ClusterArrayOp::Delete { .. } => Some("DELETE FROM ARRAY"),
            ClusterArrayOp::Flush { .. } => Some("ARRAY_FLUSH"),
            ClusterArrayOp::Compact { .. } => Some("ARRAY_COMPACT"),
        },

        PhysicalPlan::ClusterEvent(_) => None,

        PhysicalPlan::Query(op) => match op {
            QueryOp::Aggregate { .. }
            | QueryOp::HashJoin { .. }
            | QueryOp::PartialAggregate { .. }
            | QueryOp::PartialAggregateState { .. }
            | QueryOp::NestedLoopJoin { .. }
            | QueryOp::SortMergeJoin { .. }
            | QueryOp::RecursiveScan { .. }
            | QueryOp::RecursiveValue { .. }
            | QueryOp::FacetCounts { .. }
            | QueryOp::LateralTopK { .. }
            | QueryOp::LateralLoop { .. }
            | QueryOp::ShuffleJoinConsume { .. }
            | QueryOp::ShuffleAggregateConsume { .. }
            | QueryOp::ProviderScan { .. } => None,

            QueryOp::Exchange(op) => plan_write_command(&op.child),
            QueryOp::UnbudgetedScan(inner) => plan_write_command(inner),
            QueryOp::PostProcess { input, .. } => plan_write_command(input),
            QueryOp::SetOp { inputs, .. } => inputs.iter().find_map(plan_write_command),
        },

        PhysicalPlan::Meta(op) => match op {
            MetaOp::ListContinuousAggregates
            | MetaOp::ContinuousAggregatesRegistered
            | MetaOp::Cancel { .. }
            | MetaOp::ListTenantCollections { .. }
            | MetaOp::QueryStorageBytes { .. }
            | MetaOp::QueryCollectionSize { .. }
            | MetaOp::QueryAggregateWatermark { .. }
            | MetaOp::VerifyHashChain { .. }
            | MetaOp::QueryLastValues { .. }
            | MetaOp::QueryLastValue { .. }
            | MetaOp::KvDueExpiries { .. }
            | MetaOp::AwaitContinuousAggregateRefresh { .. } => None,

            MetaOp::WalAppend { .. }
            | MetaOp::TransactionBatch { .. }
            | MetaOp::StageWrite { .. }
            | MetaOp::MarkSavepoint { .. }
            | MetaOp::RollbackToSavepoint { .. }
            | MetaOp::ResolveTxnPart { .. }
            | MetaOp::StageSourcePage { .. }
            | MetaOp::ClassifyStagedWrite { .. }
            | MetaOp::CalvinResolve { .. }
            | MetaOp::ReadRedoStreamPage { .. }
            | MetaOp::ApplyTransactionRedo { .. }
            | MetaOp::SyncRefuse { .. }
            | MetaOp::DropTxnOverlay { .. }
            | MetaOp::CalvinExecuteStatic { .. }
            | MetaOp::CalvinStagePart { .. }
            | MetaOp::CalvinStageFinish { .. }
            | MetaOp::CalvinExecutePassive { .. }
            | MetaOp::CalvinExecuteActive { .. }
            | MetaOp::CalvinDrop { .. } => Some("WRITE"),
            MetaOp::RestoreTenantSnapshot { .. } | MetaOp::RestoreRedo(_) => Some("RESTORE"),
            MetaOp::CreateSnapshot | MetaOp::CreateTenantSnapshot { .. } | MetaOp::Checkpoint => {
                Some("CHECKPOINT")
            }
            MetaOp::Compact => Some("COMPACT"),
            MetaOp::RegisterContinuousAggregate { .. }
            | MetaOp::InstallAggregateImage { .. }
            | MetaOp::UnregisterContinuousAggregate { .. } => Some("CONTINUOUS AGGREGATE"),
            MetaOp::ConvertCollection { .. } => Some("CONVERT COLLECTION"),
            MetaOp::PurgeTenant { .. } => Some("PURGE TENANT"),
            MetaOp::UnregisterCollection { .. } => Some("DROP COLLECTION"),
            MetaOp::UnregisterMaterializedView { .. } => Some("DROP MATERIALIZED VIEW"),
            MetaOp::AlterArray { .. } => Some("ALTER ARRAY"),
            MetaOp::RebuildIndex { .. } => Some("REINDEX"),
            MetaOp::RefreshGraphCount { .. } => Some("GRAPH"),
            MetaOp::PutSynonymGroup { .. } => Some("CREATE SYNONYM GROUP"),
            MetaOp::DeleteSynonymGroup { .. } => Some("DROP SYNONYM GROUP"),
            MetaOp::SetCustomCrsSet { .. } => Some("CREATE SPATIAL_REF_SYS"),
            MetaOp::PurgeDepartedVShards { .. }
            | MetaOp::PurgeVersionsBelow { .. }
            | MetaOp::EnforceTimeseriesRetention { .. }
            | MetaOp::ApplyContinuousAggRetention { .. }
            | MetaOp::TemporalPurgeEdgeStore { .. }
            | MetaOp::TemporalPurgeDocumentStrict { .. }
            | MetaOp::TemporalPurgeColumnar { .. }
            | MetaOp::TemporalPurgeCrdt { .. }
            | MetaOp::TemporalPurgeArray { .. } => Some("PURGE"),
        },
    }
}
