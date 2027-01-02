// SPDX-License-Identifier: Apache-2.0

//! Which user collection a physical plan targets.
//!
//! Kept beside the plan enum rather than inside it so `plan.rs` stays the
//! single declaration of the wire shape and nothing else.

use super::{
    ClusterEventOp, ColumnarOp, DocumentOp, GraphOp, MetaOp, PhysicalPlan, QueryOp, SpatialOp,
    TextOp, TimeseriesOp, VectorOp,
};

impl PhysicalPlan {
    /// Primary read/target collection this plan touches, if it maps to
    /// exactly one user collection.
    ///
    /// The Control Plane's `extract_collection` answers a wider question:
    /// which collection a plan reads or writes, for redaction, clone
    /// interception, and read-set scoping. It reports a collection for more
    /// variants than this accessor does.
    pub fn collection(&self) -> Option<&str> {
        match self {
            PhysicalPlan::Document(op) => document_collection(op),
            PhysicalPlan::Vector(op) => vector_collection(op),
            PhysicalPlan::Text(op) => text_collection(op),
            PhysicalPlan::Graph(op) => graph_collection(op),
            PhysicalPlan::Columnar(op) => columnar_collection(op),
            PhysicalPlan::Timeseries(op) => timeseries_collection(op),
            PhysicalPlan::Spatial(op) => spatial_collection(op),
            PhysicalPlan::Query(op) => query_collection(op),
            PhysicalPlan::Meta(op) => meta_collection(op),
            PhysicalPlan::ClusterEvent(op) => cluster_event_collection(op),
            PhysicalPlan::Kv(op) => op.collection(),
            // Every CRDT op is scoped to one collection's Loro document.
            PhysicalPlan::Crdt(op) => Some(op.collection().as_str()),
            // An array is a collection for read-set tracking and the commit
            // validator's own-write exclusion: a same-transaction slice after a
            // staged put must key on the name the put's write note records.
            PhysicalPlan::Array(op) => Some(op.primary_array().name.as_str()),
            PhysicalPlan::ClusterArray(op) => Some(op.array_id().name.as_str()),
        }
    }

    /// Every user collection this plan names: each collection a committed
    /// redo install writes, or else the one [`Self::collection`] reports.
    ///
    /// A committed-redo apply installs one record that can write several
    /// collections, so [`Self::collection`] reports none for it. A caller that
    /// keys on a collection name uses this instead.
    pub fn named_collections(&self) -> Vec<&str> {
        match self {
            PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo { collections, .. }) => {
                collections.iter().map(String::as_str).collect()
            }
            PhysicalPlan::Meta(MetaOp::RestoreRedo(batch)) => {
                batch.collections.iter().map(String::as_str).collect()
            }
            _ => self.collection().into_iter().collect(),
        }
    }
}

fn document_collection(op: &DocumentOp) -> Option<&str> {
    use DocumentOp::*;
    match op {
        RegisterBatch(specs) => specs.first().map(|s| s.collection.as_str()),
        PointGet { collection, .. }
        | PointPut { collection, .. }
        | PointInsert { collection, .. }
        | PointDelete { collection, .. }
        | PointUpdate { collection, .. }
        | Scan { collection, .. }
        | BatchInsert { collection, .. }
        | RangeScan { collection, .. }
        | Register { collection, .. }
        | IndexLookup { collection, .. }
        | IndexedFetch { collection, .. }
        | DropIndex { collection, .. }
        | BackfillIndex { collection, .. }
        | Truncate { collection, .. }
        | EstimateCount { collection, .. }
        | Upsert { collection, .. }
        | BatchUpsert { collection, .. }
        | BulkUpdate { collection, .. }
        | BulkDelete { collection, .. }
        | MaterializeScan { collection, .. }
        | ApplyBalanceDelta { collection, .. } => Some(collection.as_str()),
        InsertSelect {
            target_collection, ..
        }
        | UpdateFromJoin {
            target_collection, ..
        }
        | Merge {
            target_collection, ..
        } => Some(target_collection.as_str()),
        ResolveWrite(inner) => document_collection(inner),
        ResolvedWrite { .. } => None,
    }
}

fn vector_collection(op: &VectorOp) -> Option<&str> {
    use VectorOp::*;
    match op {
        Search { collection, .. }
        | Insert { collection, .. }
        | BatchInsert { collection, .. }
        | MultiSearch { collection, .. }
        | Delete { collection, .. }
        | DeleteBySurrogate { collection, .. }
        | SetParams { collection, .. }
        | DropIndex { collection, .. }
        | QueryStats { collection, .. }
        | Seal { collection, .. }
        | CompactIndex { collection, .. }
        | Rebuild { collection, .. }
        | SparseInsert { collection, .. }
        | SparseSearch { collection, .. }
        | SparseDelete { collection, .. }
        | MultiVectorInsert { collection, .. }
        | MultiVectorDelete { collection, .. }
        | MultiVectorScoreSearch { collection, .. }
        | DirectUpsert { collection, .. }
        | DirectInsert { collection, .. }
        | DirectInsertIfAbsent { collection, .. }
        | DirectBatchWrite { collection, .. }
        | DirectDelete { collection, .. }
        | DirectTruncate { collection, .. }
        | DirectUpdate { collection, .. }
        | ResolvedDirectWrite { collection, .. } => Some(collection.as_str()),
        ResolveDirectWrite(inner) => inner.direct_write_collection(),
    }
}

fn text_collection(op: &TextOp) -> Option<&str> {
    use TextOp::*;
    match op {
        Search { collection, .. }
        | BM25ScoreScan { collection, .. }
        | PhraseSearch { collection, .. }
        | HybridSearch { collection, .. }
        | FtsIndexDoc { collection, .. }
        | FtsDeleteDoc { collection, .. }
        | HybridSearchTriple { collection, .. }
        | SetTextConfig { collection, .. }
        | RebuildIndex { collection, .. } => Some(collection.as_str()),
    }
}

fn graph_collection(op: &GraphOp) -> Option<&str> {
    use GraphOp::*;
    match op {
        RagFusion { collection, .. } => Some(collection.as_str()),
        // Endpoint/node-homed, optional-collection traversals, batches, or node labels.
        EdgePut { .. } | EdgePutBatch { .. } | EdgeDelete { .. } | EdgeDeleteBatch { .. } => None,
        ResolveEdgeDelete(_) | Hop { .. } | Neighbors { .. } | NeighborsMulti { .. } => None,
        Path { .. } | Subgraph { .. } | Algo { .. } | Match { .. } => None,
        MatchContinuation { .. } | MatchVarLenResume { .. } => None,
        BspSuperstep(_) | WccSuperstep(_) | SetNodeLabels { .. } | RemoveNodeLabels { .. } => None,
        TemporalNeighbors { .. } | Stats { .. } | NodeEdgeGuard { .. } => None,
        NodePresenceGuard { .. } | TruncateEdges { .. } | NodePresenceRead { .. } => None,
    }
}

fn columnar_collection(op: &ColumnarOp) -> Option<&str> {
    use ColumnarOp::*;
    match op {
        Scan { collection, .. }
        | Insert { collection, .. }
        | Update { collection, .. }
        | Delete { collection, .. }
        | ResolvedUpdate { collection, .. }
        | ResolvedDelete { collection, .. }
        | ResolveDml { collection, .. }
        | MaterializeScan { collection, .. }
        | Truncate { collection, .. } => Some(collection.as_str()),
    }
}

fn timeseries_collection(op: &TimeseriesOp) -> Option<&str> {
    use TimeseriesOp::*;
    match op {
        Scan { collection, .. }
        | Ingest { collection, .. }
        | Truncate { collection, .. }
        | RefreshAggregate { collection, .. }
        | Partitions { collection, .. }
        | ReadAggregate { collection, .. } => Some(collection.as_str()),
        ResolveIngest(inner) => timeseries_collection(&inner.ingest),
    }
}

fn spatial_collection(op: &SpatialOp) -> Option<&str> {
    use SpatialOp::*;
    match op {
        Insert { collection, .. } | Delete { collection, .. } | Scan { collection, .. } => {
            Some(collection.as_str())
        }
    }
}

fn query_collection(op: &QueryOp) -> Option<&str> {
    use QueryOp::*;
    match op {
        Aggregate { collection, .. }
        | PartialAggregate { collection, .. }
        | PartialAggregateState { collection, .. }
        | FacetCounts { collection, .. }
        | RecursiveScan { collection, .. } => Some(collection.as_str()),
        HashJoin {
            left_collection, ..
        }
        | NestedLoopJoin {
            left_collection, ..
        }
        | SortMergeJoin {
            left_collection, ..
        } => Some(left_collection.as_str()),
        LateralTopK {
            inner_collection, ..
        }
        | LateralLoop {
            inner_collection, ..
        } => Some(inner_collection.as_str()),
        Exchange(op) => op.child.collection(),
        UnbudgetedScan(inner) => inner.collection(),
        PostProcess { input, .. } => input.collection(),
        SetOp { .. } | ProviderScan { .. } | RecursiveValue { .. } => None,
        ShuffleJoinConsume { .. } | ShuffleAggregateConsume { .. } => None,
    }
}

fn meta_collection(op: &MetaOp) -> Option<&str> {
    use MetaOp::*;
    match op {
        SyncRefuse { collection, .. } => Some(collection.as_str()),
        WalAppend { .. } | Cancel { .. } | TransactionBatch { .. } => None,
        CreateSnapshot | Compact | Checkpoint => None,
        RegisterContinuousAggregate { .. } | InstallAggregateImage { .. } => None,
        UnregisterContinuousAggregate { .. } | ListContinuousAggregates => None,
        ContinuousAggregatesRegistered | AwaitContinuousAggregateRefresh { .. } => None,
        ConvertCollection { .. } | CreateTenantSnapshot { .. } | RestoreTenantSnapshot { .. } => {
            None
        }
        PurgeDepartedVShards { .. } | PurgeTenant { .. } | ListTenantCollections { .. } => None,
        UnregisterCollection { .. } | UnregisterMaterializedView { .. } => None,
        QueryCollectionSize { .. } | VerifyHashChain { .. } => None,
        EnforceTimeseriesRetention { .. } | TemporalPurgeEdgeStore { .. } => None,
        TemporalPurgeDocumentStrict { .. } | TemporalPurgeColumnar { .. } => None,
        TemporalPurgeCrdt { .. } | TemporalPurgeArray { .. } | AlterArray { .. } => None,
        ApplyContinuousAggRetention { .. } | QueryAggregateWatermark { .. } => None,
        QueryLastValues { .. } | QueryLastValue { .. } | RebuildIndex { .. } => None,
        CalvinExecuteStatic { .. } | CalvinExecutePassive { .. } | CalvinExecuteActive { .. } => {
            None
        }
        PutSynonymGroup { .. } | DeleteSynonymGroup { .. } | SetCustomCrsSet { .. } => None,
        StageWrite { .. } | DropTxnOverlay { .. } | MarkSavepoint { .. } => None,
        RollbackToSavepoint { .. } | CalvinDrop { .. } | ResolveTxnPart { .. } => None,
        CalvinResolve { .. } | ReadRedoStreamPage { .. } | ApplyTransactionRedo { .. } => None,
        RestoreRedo(_) | PurgeVersionsBelow { .. } | KvDueExpiries { .. } => None,
        RefreshGraphCount { .. } | QueryStorageBytes { .. } | StageSourcePage { .. } => None,
        ClassifyStagedWrite { .. } | CalvinStagePart { .. } | CalvinStageFinish { .. } => None,
    }
}

fn cluster_event_collection(op: &ClusterEventOp) -> Option<&str> {
    use ClusterEventOp::*;
    match op {
        ConsumeStream { .. } | TenantWriteMarks { .. } | SurrogateBinds { .. } => None,
        MetadataApplied { .. } | SurrogateHolders { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::{DatabaseId, QualifiedCollection};

    use crate::physical_plan::KvOp;

    #[test]
    fn a_redo_install_names_every_collection_it_writes() {
        let collections = vec!["a".to_string(), "b".to_string()];
        let redo = PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            redo: Vec::new(),
            collections,
            sum_targets: Vec::new(),
            origin: crate::physical_plan::RedoOrigin::Commit,
            calvin: None,
            reads: Vec::new(),
            snapshot_ordinal: None,
            pins: crate::physical_plan::RedoPins::default(),
        });
        assert_eq!(redo.collection(), None);
        assert_eq!(redo.named_collections(), vec!["a", "b"]);
    }

    #[test]
    fn a_single_collection_plan_names_its_collection() {
        let get = PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
            key: Vec::new(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        assert_eq!(get.named_collections(), vec!["users"]);
        assert!(
            PhysicalPlan::Meta(MetaOp::Checkpoint)
                .named_collections()
                .is_empty()
        );
    }

    fn post_process(input: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::PostProcess {
            input: Box::new(input),
            input_rows: Default::default(),
            filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
        })
    }

    fn empty_provider_scan() -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: None,
            rows: Vec::new(),
            sources: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            system_time: nodedb_types::SystemTimeScope::Current,
            spill_path: None,
        })
    }

    #[test]
    fn single_collection_search_and_query_plans_report_their_collection() {
        let items = QualifiedCollection::new(DatabaseId::DEFAULT, "items");
        let other = QualifiedCollection::new(DatabaseId::DEFAULT, "other");

        let cases: Vec<(&str, PhysicalPlan)> = vec![
            (
                "VectorOp::SparseSearch",
                PhysicalPlan::Vector(VectorOp::SparseSearch {
                    collection: items.clone(),
                    field_name: "terms".to_string(),
                    query_entries: Vec::new(),
                    top_k: Some(10),
                    filters: Vec::new(),
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "VectorOp::MultiVectorScoreSearch",
                PhysicalPlan::Vector(VectorOp::MultiVectorScoreSearch {
                    collection: items.clone(),
                    field_name: "emb".to_string(),
                    query_vector: Vec::new(),
                    top_k: 10,
                    ef_search: 0,
                    mode: "max_sim".to_string(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "QueryOp::SortMergeJoin",
                PhysicalPlan::Query(QueryOp::SortMergeJoin {
                    left_collection: items.clone(),
                    right_collection: other,
                    on: Vec::new(),
                    join_type: "inner".to_string(),
                    limit: 0,
                    pre_sorted: false,
                    left_rls_filters: Vec::new(),
                    right_rls_filters: Vec::new(),
                    left_input: None,
                    right_input: None,
                    system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "QueryOp::RecursiveScan",
                PhysicalPlan::Query(QueryOp::RecursiveScan {
                    collection: items.clone(),
                    rls_filters: Vec::new(),
                    base_filters: Vec::new(),
                    recursive_filters: Vec::new(),
                    join_link: None,
                    max_iterations: 100,
                    distinct: false,
                    limit: usize::MAX,
                    step: crate::physical_plan::RecursiveStep::default(),
                    input: None,
                    system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "QueryOp::LateralTopK",
                PhysicalPlan::Query(QueryOp::LateralTopK {
                    outer_plan: Box::new(empty_provider_scan()),
                    outer_alias: "u".to_string(),
                    inner_collection: items.clone(),
                    inner_filters: Vec::new(),
                    inner_rls_filters: Vec::new(),
                    inner_order_by: Vec::new(),
                    inner_limit: 1,
                    inner_computed: Vec::new(),
                    correlation_keys: Vec::new(),
                    lateral_alias: "best".to_string(),
                    projection: Vec::new(),
                    join_filters: Vec::new(),
                    on_subqueries: Vec::new(),
                    left_join: false,
                    inner_system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "QueryOp::LateralLoop",
                PhysicalPlan::Query(QueryOp::LateralLoop {
                    outer_plan: Box::new(empty_provider_scan()),
                    outer_alias: "u".to_string(),
                    inner_collection: items.clone(),
                    inner_filters: Vec::new(),
                    inner_rls_filters: Vec::new(),
                    inner_order_by: Vec::new(),
                    inner_limit: 1,
                    inner_computed: Vec::new(),
                    correlation_predicates: Vec::new(),
                    lateral_alias: "recent".to_string(),
                    projection: Vec::new(),
                    join_filters: Vec::new(),
                    on_subqueries: Vec::new(),
                    left_join: false,
                    outer_row_cap: 1000,
                    inner_system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
            (
                "QueryOp::PartialAggregateState",
                PhysicalPlan::Query(QueryOp::PartialAggregateState {
                    collection: items,
                    input: None,
                    group_by: Vec::new(),
                    aggregates: Vec::new(),
                    filters: Vec::new(),
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                }),
            ),
        ];

        for (label, plan) in cases {
            assert_eq!(plan.collection(), Some("items"), "{label}");
            assert_eq!(
                post_process(plan).collection(),
                Some("items"),
                "PostProcess({label})"
            );
        }
    }
}
