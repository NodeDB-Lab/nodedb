// SPDX-License-Identifier: BUSL-1.1

//! The classification table itself: one exhaustive arm per physical-plan
//! variant. The contract it implements — which variants deliberately diverge
//! from the `to_replicated_entry` oracle, and why — is documented on
//! [`super`].

use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::{
    ArrayOp, ClusterArrayOp, ColumnarOp, CrdtOp, DocumentOp, GraphOp, KvOp, MetaOp, QueryOp,
    SpatialOp, TextOp, TimeseriesOp, VectorOp,
};

/// Whether an in-transaction statement's plan must be buffered for COMMIT-time
/// replay (`true`) or can execute as a read (`false`). Mirrors
/// `to_replicated_entry(..).is_some()`, except the flipped variants below.
pub fn plan_requires_txn_buffering(plan: &PhysicalPlan) -> bool {
    match plan {
        // ---- Document: encoded (buffered) ----
        PhysicalPlan::Document(
            DocumentOp::PointPut { .. }
            | DocumentOp::PointInsert { .. }
            | DocumentOp::PointDelete { .. }
            | DocumentOp::PointUpdate { .. }
            | DocumentOp::Upsert { .. }
            // A cross-shard materialized-sum move: staged as the target row's
            // post-image, which the transaction's redo record carries.
            | DocumentOp::ApplyBalanceDelta { .. },
        ) => true,

        // A predicate write stages with its prediction in a transaction
        // (`predicted_stage`), which re-reads its rows and replaces any
        // predicted surrogate or edge set the plan carries. A form that
        // carries one applies at once outside a transaction, through Calvin,
        // and never applies at the statement inside one.
        PhysicalPlan::Document(DocumentOp::BulkDelete { .. } | DocumentOp::BulkUpdate { .. }) => {
            true
        }

        // ---- Document: reads / DDL, not encoded ----
        PhysicalPlan::Document(
            DocumentOp::PointGet { .. }
            | DocumentOp::Scan { .. }
            | DocumentOp::RangeScan { .. }
            | DocumentOp::Register { .. }
            | DocumentOp::RegisterBatch(_)
            | DocumentOp::IndexLookup { .. }
            | DocumentOp::IndexedFetch { .. }
            | DocumentOp::EstimateCount { .. }
            | DocumentOp::MaterializeScan { .. }
            // Read-only classification pass issued by the Control-Plane expander itself.
            | DocumentOp::ResolveWrite(_)
            // Built by write-resolve on the autocommit path, proposed straight through Raft.
            | DocumentOp::ResolvedWrite { .. },
        ) => false,

        // ---- Document: index DDL — encoded, but autocommit-only ----
        // Like the KV and vector index DDL: each rides its own autocommit
        // `DocumentIndexBuild` / `DocumentIndexRetire` record, and a
        // transaction's redo record carries no index DDL.
        PhysicalPlan::Document(DocumentOp::DropIndex { .. } | DocumentOp::BackfillIndex { .. }) => {
            false
        }

        // `Merge`/`UpdateFromJoin`/`InsertSelect` never reach the log — the
        // session expander stages them as point ops, and the log has no
        // encoder for their unresolved form. The expander also reshapes a
        // `BatchInsert` page into point inserts and a `BatchUpsert` page into
        // point upserts, which stage like any other point write.
        PhysicalPlan::Document(
            DocumentOp::BatchInsert { .. }
            | DocumentOp::BatchUpsert { .. }
            | DocumentOp::Merge { .. }
            | DocumentOp::UpdateFromJoin { .. }
            | DocumentOp::InsertSelect { .. },
        ) => true,

        // `Truncate` is staged as an overlay marker and replays through the
        // live truncate at COMMIT, so ROLLBACK undoes it.
        PhysicalPlan::Document(DocumentOp::Truncate { .. }) => true,

        // ---- Vector: encoded (buffered) ----
        PhysicalPlan::Vector(
            VectorOp::Insert { .. } | VectorOp::BatchInsert { .. } | VectorOp::Delete { .. },
        ) => true,
        // ---- Vector: index DDL — encoded, but autocommit-only ----
        // Like the KV and document index DDL: each rides its own autocommit
        // `VectorParams` / `VectorIndexDrop` record, and a transaction's redo
        // record carries no index DDL, so it executes at the statement.
        PhysicalPlan::Vector(VectorOp::SetParams { .. } | VectorOp::DropIndex { .. }) => false,

        // ---- Vector: reads, not encoded ----
        PhysicalPlan::Vector(
            VectorOp::Search { .. }
            | VectorOp::MultiSearch { .. }
            | VectorOp::QueryStats { .. }
            | VectorOp::SparseSearch { .. }
            | VectorOp::MultiVectorScoreSearch { .. },
        ) => false,

        // `to_replicated_entry` encodes all ten (`encode/vector.rs`) — a plain
        // oracle-matching write, not a divergence. See `vector_variants_match_oracle`.
        PhysicalPlan::Vector(
            VectorOp::DeleteBySurrogate { .. }
            | VectorOp::SparseInsert { .. }
            | VectorOp::SparseDelete { .. }
            | VectorOp::MultiVectorInsert { .. }
            | VectorOp::MultiVectorDelete { .. }
            | VectorOp::DirectUpsert { .. }
            | VectorOp::DirectInsert { .. }
            | VectorOp::DirectInsertIfAbsent { .. }
            | VectorOp::DirectDelete { .. }
            | VectorOp::DirectTruncate { .. }
            | VectorOp::DirectUpdate { .. },
        ) => true,

        // The session expander reshapes a page into the point writes of its
        // intent, which stage like any other point write. The log has no
        // encoder for the unresolved page.
        PhysicalPlan::Vector(VectorOp::DirectBatchWrite { .. }) => true,

        // DDL/Alter, not encoded.
        PhysicalPlan::Vector(
            VectorOp::Seal { .. } | VectorOp::CompactIndex { .. } | VectorOp::Rebuild { .. },
        ) => false,

        // Read-only classification pass issued by the write-resolve orchestrator.
        PhysicalPlan::Vector(VectorOp::ResolveDirectWrite(_)) => false,

        // ---- Vector: resolved write — encoded, but autocommit-only ----
        // Built by write-resolve on the autocommit path, proposed straight through Raft.
        PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite { .. }) => false,

        // ---- Crdt: encoded (buffered) ----
        // Raw delta applies need preview admission before proposal; `route_in_tx_write` rejects them.
        PhysicalPlan::Crdt(
            CrdtOp::ImportSnapshot { .. }
            | CrdtOp::ListInsert { .. }
            | CrdtOp::ListDelete { .. }
            | CrdtOp::ListMove { .. }
            | CrdtOp::DocUpsert { .. }
            | CrdtOp::DocDelete { .. }
            | CrdtOp::DocDeleteMany { .. }
            // Staged as an overlay marker, replayed through the live
            // truncate at COMMIT, so ROLLBACK undoes it.
            | CrdtOp::DocTruncate { .. },
        ) => true,

        // ---- Crdt: raw Apply is rejected in transactions; reads are not encoded ----
        PhysicalPlan::Crdt(
            CrdtOp::Apply { .. }
            | CrdtOp::ApplyAuthenticated { .. }
            | CrdtOp::Read { .. }
            | CrdtOp::PreviewApply { .. }
            | CrdtOp::BuildMergeDelta { .. }
            | CrdtOp::ReadConstraints { .. }
            | CrdtOp::GetPolicy { .. }
            | CrdtOp::ReadAtVersion { .. }
            | CrdtOp::GetVersionVector { .. }
            | CrdtOp::ExportDelta { .. },
        ) => false,

        // Constraint installs arrive from the committed Raft applier, and a
        // restore only previews a delta. Resolve emits no redo sub-record for
        // either: neither changes a row.
        PhysicalPlan::Crdt(
            CrdtOp::SetConstraints { .. }
            | CrdtOp::DropConstraints { .. }
            | CrdtOp::RestoreToVersion { .. },
        ) => true,

        // DDL/Alter, not encoded.
        PhysicalPlan::Crdt(CrdtOp::SetPolicy { .. } | CrdtOp::CompactAtVersion { .. }) => false,

        // ---- Graph: encoded (buffered) ----
        PhysicalPlan::Graph(
            GraphOp::EdgePut { .. }
            | GraphOp::EdgeDelete { .. }
            | GraphOp::SetNodeLabels { .. }
            | GraphOp::RemoveNodeLabels { .. }
            | GraphOp::EdgePutBatch { .. }
            | GraphOp::EdgeDeleteBatch { .. }
            | GraphOp::TruncateEdges { .. },
        ) => true,

        // ---- Graph: a node delete's guards, buffered though not encoded ----
        // They write nothing and replicate nothing, but COMMIT runs them
        // against the state the transaction commits on.
        PhysicalPlan::Graph(GraphOp::NodeEdgeGuard { .. } | GraphOp::NodePresenceGuard { .. }) => {
            true
        }

        // ---- Graph: reads, not encoded ----
        PhysicalPlan::Graph(
            // Resolve pass is read-only; `to_replicated_entry` reports `None`.
            GraphOp::ResolveEdgeDelete(_)
            | GraphOp::Hop { .. }
            | GraphOp::Neighbors { .. }
            | GraphOp::NeighborsMulti { .. }
            | GraphOp::Path { .. }
            | GraphOp::Subgraph { .. }
            | GraphOp::RagFusion { .. }
            | GraphOp::Algo { .. }
            | GraphOp::Match { .. }
            | GraphOp::MatchContinuation { .. }
            | GraphOp::MatchVarLenResume { .. }
            | GraphOp::BspSuperstep(_)
            | GraphOp::WccSuperstep(_)
            | GraphOp::TemporalNeighbors { .. }
            | GraphOp::Stats { .. }
            | GraphOp::NodePresenceRead { .. },
        ) => false,

        // ---- Kv: encoded (buffered) ----
        PhysicalPlan::Kv(
            KvOp::Put { .. }
            | KvOp::Delete { .. }
            | KvOp::Insert { .. }
            | KvOp::InsertIfAbsent { .. }
            | KvOp::InsertOnConflictUpdate { .. }
            | KvOp::BatchPut { .. }
            | KvOp::Incr { .. }
            | KvOp::IncrFloat { .. }
            | KvOp::Cas { .. }
            | KvOp::GetSet { .. }
            | KvOp::RegisterSortedIndex { .. }
            | KvOp::DropSortedIndex { .. }
            | KvOp::FieldSet { .. }
            | KvOp::Transfer { .. }
            | KvOp::TransferItem { .. },
        ) => true,
        // `Expire`/`Persist` are buffered: staging records the TTL change in
        // the overlay and COMMIT resolves it into the redo record.
        PhysicalPlan::Kv(KvOp::Expire { .. } | KvOp::Persist { .. }) => true,

        // ---- Kv: reads, not encoded ----
        PhysicalPlan::Kv(
            KvOp::Get { .. }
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
            | KvOp::MaterializeScan { .. }
            // Read-only: reports what a governed write will apply; encodes nothing.
            | KvOp::ResolveWrite(_),
        ) => false,

        // ---- Kv: truncate — encoded (buffered) ----
        // Staged as an overlay marker; replays through the live truncate at COMMIT.
        PhysicalPlan::Kv(KvOp::Truncate { .. }) => true,

        // ---- Kv: index DDL — encoded, but autocommit-only ----
        // Inverse divergence: encoded, but transaction resolve rejects them.
        PhysicalPlan::Kv(KvOp::RegisterIndex { .. } | KvOp::DropIndex { .. }) => false,

        // ---- Kv: resolved write — encoded, but autocommit-only ----
        // Same inverse divergence: encoded, but transaction resolve rejects it.
        PhysicalPlan::Kv(KvOp::ResolvedWrite { .. }) => false,

        // ---- Kv: predicate DML — encoded (buffered) ----
        // Staged per matched row at statement time; COMMIT replays the live
        // handler in statement order, like Document `BulkUpdate`/`BulkDelete`.
        PhysicalPlan::Kv(KvOp::PredicateUpdate { .. } | KvOp::PredicateDelete { .. }) => true,

        // ---- Columnar: encoded (buffered) ----
        PhysicalPlan::Columnar(
            ColumnarOp::Insert { .. }
            | ColumnarOp::Delete { .. }
            | ColumnarOp::Update { .. }
            | ColumnarOp::ResolvedUpdate { .. }
            | ColumnarOp::ResolvedDelete { .. }
            | ColumnarOp::Truncate { .. },
        ) => true,
        // ---- Columnar: reads, not encoded ----
        // `ResolveDml` mirrors the oracle: `to_replicated_entry` returns `None` for it.
        PhysicalPlan::Columnar(
            ColumnarOp::Scan { .. }
                | ColumnarOp::MaterializeScan { .. }
                | ColumnarOp::ResolveDml { .. },
        ) => false,

        // ---- Timeseries ----
        PhysicalPlan::Timeseries(
            TimeseriesOp::Ingest { .. }
            | TimeseriesOp::Truncate { .. }
            | TimeseriesOp::RefreshAggregate { .. },
        ) => true,
        // Resolve pass is read-only; `to_replicated_entry` reports `None`.
        // Partition maintenance changes no row, and reports `None` too.
        PhysicalPlan::Timeseries(
            TimeseriesOp::Scan { .. }
                | TimeseriesOp::ResolveIngest(_)
                | TimeseriesOp::Partitions { .. }
                | TimeseriesOp::ReadAggregate { .. },
        ) => false,

        // ---- Text: encoded (buffered) ----
        PhysicalPlan::Text(TextOp::FtsIndexDoc { .. } | TextOp::FtsDeleteDoc { .. }) => true,
        // ---- Text: reads / DDL, not encoded ----
        PhysicalPlan::Text(
            TextOp::Search { .. }
            | TextOp::BM25ScoreScan { .. }
            | TextOp::PhraseSearch { .. }
            | TextOp::HybridSearch { .. }
            | TextOp::HybridSearchTriple { .. }
            | TextOp::SetTextConfig { .. }
            | TextOp::RebuildIndex { .. },
        ) => false,

        // ---- Spatial: encoded (buffered) ----
        PhysicalPlan::Spatial(SpatialOp::Insert { .. } | SpatialOp::Delete { .. }) => true,
        // ---- Spatial: reads, not encoded ----
        PhysicalPlan::Spatial(SpatialOp::Scan { .. }) => false,

        // ---- Query: coordinator-side data movement / joins / aggregates — all reads.
        PhysicalPlan::Query(
            QueryOp::Exchange(_)
            | QueryOp::UnbudgetedScan(_)
            | QueryOp::ProviderScan { .. }
            | QueryOp::Aggregate { .. }
            | QueryOp::PartialAggregate { .. }
            | QueryOp::PartialAggregateState { .. }
            | QueryOp::HashJoin { .. }
            | QueryOp::ShuffleJoinConsume { .. }
            | QueryOp::ShuffleAggregateConsume { .. }
            | QueryOp::NestedLoopJoin { .. }
            | QueryOp::SortMergeJoin { .. }
            | QueryOp::FacetCounts { .. }
            | QueryOp::RecursiveScan { .. }
            | QueryOp::RecursiveValue { .. }
            | QueryOp::LateralTopK { .. }
            | QueryOp::LateralLoop { .. }
            | QueryOp::PostProcess { .. }
            | QueryOp::SetOp { .. },
        ) => false,

        // ---- Meta: control / maintenance ops — internal orchestration, never a client `task.plan`.
        PhysicalPlan::Meta(
            MetaOp::WalAppend { .. }
            | MetaOp::Cancel { .. }
            | MetaOp::TransactionBatch { .. }
            | MetaOp::CreateSnapshot
            | MetaOp::Compact
            | MetaOp::Checkpoint
            | MetaOp::RegisterContinuousAggregate { .. }
            | MetaOp::InstallAggregateImage { .. }
            | MetaOp::UnregisterContinuousAggregate { .. }
            | MetaOp::ListContinuousAggregates
            | MetaOp::ContinuousAggregatesRegistered
            | MetaOp::AwaitContinuousAggregateRefresh { .. }
            | MetaOp::ConvertCollection { .. }
            | MetaOp::CreateTenantSnapshot { .. }
            | MetaOp::RestoreTenantSnapshot { .. }
            | MetaOp::PurgeDepartedVShards { .. }
            | MetaOp::PurgeVersionsBelow { .. }
            | MetaOp::KvDueExpiries { .. }
            | MetaOp::ListTenantCollections { .. }
            | MetaOp::RefreshGraphCount { .. }
            | MetaOp::QueryStorageBytes { .. }
            | MetaOp::PurgeTenant { .. }
            | MetaOp::UnregisterCollection { .. }
            | MetaOp::UnregisterMaterializedView { .. }
            | MetaOp::QueryCollectionSize { .. }
            | MetaOp::EnforceTimeseriesRetention { .. }
            | MetaOp::TemporalPurgeEdgeStore { .. }
            | MetaOp::TemporalPurgeDocumentStrict { .. }
            | MetaOp::TemporalPurgeColumnar { .. }
            | MetaOp::TemporalPurgeCrdt { .. }
            | MetaOp::TemporalPurgeArray { .. }
            | MetaOp::AlterArray { .. }
            | MetaOp::ApplyContinuousAggRetention { .. }
            | MetaOp::QueryAggregateWatermark { .. }
            | MetaOp::QueryLastValues { .. }
            | MetaOp::QueryLastValue { .. }
            | MetaOp::VerifyHashChain { .. }
            | MetaOp::CalvinExecuteStatic { .. }
            | MetaOp::CalvinStagePart { .. }
            | MetaOp::CalvinStageFinish { .. }
            | MetaOp::CalvinExecutePassive { .. }
            | MetaOp::CalvinExecuteActive { .. }
            | MetaOp::RebuildIndex { .. }
            | MetaOp::PutSynonymGroup { .. }
            | MetaOp::DeleteSynonymGroup { .. }
            | MetaOp::SetCustomCrsSet { .. }
            | MetaOp::StageWrite { .. }
            | MetaOp::DropTxnOverlay { .. }
            | MetaOp::MarkSavepoint { .. }
            | MetaOp::RollbackToSavepoint { .. }
            | MetaOp::CalvinDrop { .. }
            | MetaOp::CalvinResolve { .. }
            | MetaOp::ReadRedoStreamPage { .. }
            | MetaOp::ResolveTxnPart { .. }
            | MetaOp::ApplyTransactionRedo { .. }
            | MetaOp::RestoreRedo(_)
            | MetaOp::StageSourcePage { .. }
            | MetaOp::ClassifyStagedWrite { .. },
        ) => false,

        // ---- Meta: sync refusal — encoded, but autocommit-only ----
        // A sync session proposes it on its own `SyncRefuse` entry. No
        // transaction carries it.
        PhysicalPlan::Meta(MetaOp::SyncRefuse { .. }) => false,

        // ---- Array reads / DDL / Flush: `to_replicated_entry` returns `None` — matches oracle.
        PhysicalPlan::Array(
            ArrayOp::OpenArray { .. }
            | ArrayOp::Slice { .. }
            | ArrayOp::Aggregate { .. }
            | ArrayOp::Elementwise { .. }
            | ArrayOp::Flush { .. }
            | ArrayOp::Compact { .. }
            | ArrayOp::SurrogateBitmapScan { .. }
            | ArrayOp::DropArray { .. }
            | ArrayOp::RekeyArray { .. }
            | ArrayOp::PurgeArrayDrop { .. },
        ) => false,
        // Buffered and encoded — matches oracle. `to_replicated_entry` emits
        // `ArrayCellPut`/`ArrayCellDelete`. Also stageable (`is_stageable_write`),
        // so the statement answers with a real count and same-transaction reads
        // see the cell through `ArrayTxnOverlay`.
        PhysicalPlan::Array(ArrayOp::Put { .. } | ArrayOp::Delete { .. }) => true,

        // ---- ClusterArray: coordinator-only, never touched by `to_replicated_entry`.
        PhysicalPlan::ClusterArray(
            ClusterArrayOp::Slice { .. }
            | ClusterArrayOp::Agg { .. }
            | ClusterArrayOp::Elementwise { .. }
            | ClusterArrayOp::Flush { .. }
            | ClusterArrayOp::Compact { .. },
        ) => false,
        // Buffered but unencoded: `session::txn_expand` reshapes the routing
        // wrapper into per-shard `ArrayOp::Put`/`Delete` before it enters the
        // buffer, so COMMIT replays those and never the wrapper itself.
        PhysicalPlan::ClusterArray(ClusterArrayOp::Put { .. } | ClusterArrayOp::Delete { .. }) => {
            true
        }
        PhysicalPlan::ClusterEvent(_) => false,
    }
}

/// Equivalence regression: `plan_requires_txn_buffering` must match
/// `to_replicated_entry(..).is_some()` for every leaf variant except the
/// flipped set (pinned separately via `assert_buffered_but_unencoded`).
#[cfg(test)]
#[path = "classify_tests.rs"]
mod tests;
