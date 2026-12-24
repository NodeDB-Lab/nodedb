use nodedb_physical::physical_plan::{DocumentOp, StorageMode};
use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::bridge::envelope::PhysicalPlan;

use super::*;

fn docs() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "docs")
}

fn qualified(name: &str) -> String {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
        .as_str()
        .to_string()
}

/// Assert every plan reports `expected`.
fn assert_names(plans: Vec<PhysicalPlan>, expected: &str) {
    for plan in plans {
        assert_eq!(extract_collection(&plan), Some(expected), "{plan:?}");
    }
}

fn estimate(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        field: "id".into(),
    })
}

fn provider_scan() -> PhysicalPlan {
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

fn lateral_top_k(outer: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::LateralTopK {
        outer_plan: Box::new(outer),
        outer_alias: "o".into(),
        inner_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inner"),
        inner_filters: Vec::new(),
        inner_rls_filters: Vec::new(),
        inner_order_by: Vec::new(),
        inner_limit: 1,
        inner_computed: Vec::new(),
        correlation_keys: Vec::new(),
        lateral_alias: "l".into(),
        projection: Vec::new(),
        join_filters: Vec::new(),
        on_subqueries: Vec::new(),
        left_join: false,
        inner_system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn lateral_loop(outer: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::LateralLoop {
        outer_plan: Box::new(outer),
        outer_alias: "o".into(),
        inner_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inner"),
        inner_filters: Vec::new(),
        inner_rls_filters: Vec::new(),
        inner_order_by: Vec::new(),
        inner_limit: usize::MAX,
        inner_computed: Vec::new(),
        correlation_predicates: Vec::new(),
        lateral_alias: "l".into(),
        projection: Vec::new(),
        join_filters: Vec::new(),
        on_subqueries: Vec::new(),
        left_join: false,
        outer_row_cap: 0,
        inner_system_time: nodedb_types::SystemTimeScope::Current,
    })
}

#[test]
fn query_row_ops_name_their_collection() {
    assert_names(
        vec![
            PhysicalPlan::Query(QueryOp::SortMergeJoin {
                left_collection: docs(),
                right_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "r"),
                on: Vec::new(),
                join_type: "inner".into(),
                limit: 0,
                pre_sorted: false,
                left_rls_filters: Vec::new(),
                right_rls_filters: Vec::new(),
                left_input: None,
                right_input: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            PhysicalPlan::Query(QueryOp::RecursiveScan {
                collection: docs(),
                rls_filters: Vec::new(),
                base_filters: Vec::new(),
                recursive_filters: Vec::new(),
                join_link: None,
                max_iterations: 1,
                distinct: false,
                limit: 0,
                step: nodedb_physical::physical_plan::RecursiveStep::default(),
                input: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ],
        docs().as_str(),
    );
}

/// A lateral join reports its outer side, else its inner collection.
#[test]
fn a_lateral_join_names_its_outer_then_its_inner_collection() {
    assert_names(
        vec![
            lateral_top_k(estimate("docs")),
            lateral_loop(estimate("docs")),
        ],
        &qualified("docs"),
    );
    assert_names(
        vec![
            lateral_top_k(provider_scan()),
            lateral_loop(provider_scan()),
        ],
        &qualified("inner"),
    );
}

#[test]
fn meta_row_ops_name_their_collection() {
    assert_names(
        vec![
            PhysicalPlan::Meta(MetaOp::ConvertCollection {
                collection: docs(),
                target_type: "kv".into(),
                schema_json: "{}".into(),
                source_storage_mode: StorageMode::Schemaless,
                target_storage_mode: StorageMode::Schemaless,
                generation: 1,
                incarnation: nodedb_types::Hlc::ZERO,
            }),
            PhysicalPlan::Meta(MetaOp::VerifyHashChain { collection: docs() }),
            PhysicalPlan::Meta(MetaOp::EnforceTimeseriesRetention {
                collection: docs(),
                max_age_ms: 0,
                decided_ms: 0,
                aggregates: Vec::new(),
            }),
            PhysicalPlan::Meta(MetaOp::TemporalPurgeEdgeStore {
                tenant_id: 1,
                collection: docs(),
                cutoff_system_ms: 0,
            }),
            PhysicalPlan::Meta(MetaOp::TemporalPurgeDocumentStrict {
                tenant_id: 1,
                collection: docs(),
                cutoff_system_ms: 0,
            }),
            PhysicalPlan::Meta(MetaOp::TemporalPurgeColumnar {
                tenant_id: 1,
                collection: docs(),
                cutoff_system_ms: 0,
                decided_ms: 0,
                aggregates: Vec::new(),
            }),
            PhysicalPlan::Meta(MetaOp::TemporalPurgeCrdt {
                tenant_id: 1,
                collection: docs(),
                cutoff_system_ms: 0,
            }),
            PhysicalPlan::Meta(MetaOp::QueryLastValues {
                collection: docs(),
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            PhysicalPlan::Meta(MetaOp::QueryLastValue {
                collection: docs(),
                series_id: 7,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            PhysicalPlan::Meta(MetaOp::RebuildIndex {
                collection: docs(),
                index_name: None,
                concurrent: false,
            }),
            PhysicalPlan::Meta(MetaOp::StageWrite {
                plan: Box::new(estimate("docs")),
                check_facts: Vec::new(),
            }),
        ],
        docs().as_str(),
    );
}
