use super::rewrite_system_time;
use crate::control::server::shared::plan_util::extract_collection;
use nodedb_graph::{Direction, GraphTraversalOptions};
use nodedb_physical::physical_plan::{
    ColumnarOp, DocumentOp, ExchangeMode, ExchangeOp, GraphOp, PhysicalPlan, QueryOp, TextOp,
    VectorOp,
};
use nodedb_types::QualifiedCollection;
use nodedb_types::SystemTimeScope;
use nodedb_types::vector_distance::DistanceMetric;

const COLL: &str = "7/users";

/// `COLL` as database 7 stores it.
fn coll() -> QualifiedCollection {
    QualifiedCollection::from_stored(nodedb_types::DatabaseId::new(7), COLL.to_string())
        .expect("qualified for database 7")
}

/// Wrap a plan the way the converter wraps every sharded source.
fn gather(plan: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(plan),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }))
}

/// One representative plan per collection-carrying variant accepted by
/// `PhysicalPlan::is_sharded_source`. Graph traversal ops are sharded
/// sources too but carry no collection (keyed by node/edge label
/// instead); `RagFusion` is the one graph op that names one, and it's
/// covered here.
fn sharded_source_plans() -> Vec<(&'static str, PhysicalPlan)> {
    vec![
        (
            "document_scan",
            PhysicalPlan::Document(DocumentOp::Scan {
                collection: coll(),
                limit: 10,
                offset: 0,
                sort_keys: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                distinct: false,
                projection: Vec::new(),
                computed_columns: Vec::new(),
                window_functions: Vec::new(),
                system_time: SystemTimeScope::default(),
                valid_at_ms: None,
                prefilter: None,
            }),
        ),
        (
            "columnar_scan",
            PhysicalPlan::Columnar(ColumnarOp::Scan {
                collection: coll(),
                projection: Vec::new(),
                limit: 10,
                filters: Vec::new(),
                rls_filters: Vec::new(),
                sort_keys: Vec::new(),
                system_time: SystemTimeScope::default(),
                valid_at_ms: None,
                prefilter: None,
                computed_columns: Vec::new(),
            }),
        ),
        (
            "partial_aggregate",
            PhysicalPlan::Query(QueryOp::PartialAggregate {
                collection: coll(),
                group_by: Vec::new(),
                aggregates: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "partial_aggregate_state",
            PhysicalPlan::Query(QueryOp::PartialAggregateState {
                collection: coll(),
                input: None,
                group_by: Vec::new(),
                aggregates: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "vector_search",
            PhysicalPlan::Vector(VectorOp::Search {
                collection: coll(),
                query_vector: vec![0.0, 1.0],
                top_k: Some(4),
                ef_search: 16,
                metric: Some(DistanceMetric::L2),
                filter_bitmap: None,
                field_name: "emb".to_string(),
                rls_filters: Vec::new(),
                filters: Vec::new(),
                inline_prefilter_plan: None,
                ann_options: nodedb_types::VectorAnnOptions::default(),
                skip_payload_fetch: false,
                payload_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "text_search",
            PhysicalPlan::Text(TextOp::Search {
                collection: coll(),
                field: None,
                query: "hello".to_string(),
                top_k: 4,
                mode: nodedb_types::text_search::QueryMode::And,
                fuzzy: false,
                prefilter: None,
                filters: Vec::new(),
                rls_filters: Vec::new(),
                scores: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "text_bm25_score_scan",
            PhysicalPlan::Text(TextOp::BM25ScoreScan {
                collection: coll(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                scores: vec![nodedb_physical::physical_plan::TextScoreSpec {
                    field: None,
                    query: "hello".to_string(),
                    mode: nodedb_types::text_search::QueryMode::And,
                    fuzzy: false,
                    alias: "score".to_string(),
                }],
                bound: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "text_hybrid_search",
            PhysicalPlan::Text(TextOp::HybridSearch {
                collection: coll(),
                vector_field: String::new(),
                query_vector: vec![0.0, 1.0],
                text_field: None,
                query_text: "hello".to_string(),
                filters: Vec::new(),
                top_k: 4,
                ef_search: 16,
                mode: nodedb_types::text_search::QueryMode::And,
                fuzzy: false,
                rrf_k: (60.0, 60.0),
                filter_bitmap: None,
                rls_filters: Vec::new(),
                score_alias: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "text_hybrid_search_triple",
            PhysicalPlan::Text(TextOp::HybridSearchTriple {
                collection: coll(),
                vector_field: String::new(),
                query_vector: vec![0.0, 1.0],
                text_field: None,
                query_text: "hello".to_string(),
                filters: Vec::new(),
                graph_seed_id: "n1".to_string(),
                graph_depth: 1,
                graph_edge_label: None,
                top_k: 4,
                ef_search: 16,
                mode: nodedb_types::text_search::QueryMode::And,
                fuzzy: false,
                rrf_k: (60.0, 60.0, 60.0),
                filter_bitmap: None,
                rls_filters: Vec::new(),
                score_alias: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "graph_rag_fusion",
            PhysicalPlan::Graph(GraphOp::RagFusion {
                collection: coll(),
                query_vector: vec![0.0, 1.0],
                vector_top_k: 4,
                edge_label: None,
                direction: Direction::Out,
                expansion_depth: 1,
                final_top_k: 4,
                rrf_k: (60.0, 60.0),
                rrf_k_triple: None,
                vector_field: "emb".to_string(),
                options: GraphTraversalOptions::default(),
                bm25_query: None,
                bm25_field: None,
                stage: nodedb_physical::physical_plan::RagStage::Local,
                scope: nodedb_physical::physical_plan::GraphReadScope::default(),
            }),
        ),
    ]
}

/// Every sharded source the converter wraps in `Exchange{Gather}` must
/// still be reachable by the collection extractor the clone resolver runs
/// on the first task. When it is not, the resolver reads a cloned
/// collection as "not a clone" and the query silently returns zero source
/// rows.
#[test]
fn clone_resolver_sees_through_the_converter_wrapper() {
    for (name, plan) in sharded_source_plans() {
        assert!(
            plan.is_sharded_source(),
            "{name}: plan is no longer a sharded source — update this list"
        );
        assert_eq!(
            extract_collection(&plan),
            Some(COLL),
            "{name}: bare plan must expose its collection"
        );
        assert_eq!(
            extract_collection(&gather(plan)),
            Some(COLL),
            "{name}: wrapped plan must expose its collection"
        );
    }
}

/// The default arm refuses a plan when it is classified `Read` AND its
/// collection is extractable. Both inputs must hold for every sharded
/// source, or an unrewritable read falls through to `NoSourceTask` and
/// answers from the target alone.
#[test]
fn every_sharded_source_is_a_classified_read() {
    for (name, plan) in sharded_source_plans() {
        assert_eq!(
            crate::control::security::identity::required_permission(&plan),
            crate::control::security::identity::Permission::Read,
            "{name}: a sharded source must classify as a read"
        );
        assert_eq!(
            extract_collection(&gather(plan)),
            Some(COLL),
            "{name}: the refusal check must see the collection"
        );
    }
}

/// `PostProcess` is the other wrapper the converter puts over a
/// materialized subquery body.
#[test]
fn clone_resolver_sees_through_post_process() {
    for (name, plan) in sharded_source_plans() {
        let wrapped = PhysicalPlan::Query(QueryOp::PostProcess {
            input: Box::new(gather(plan)),
            input_rows: Default::default(),
            filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
        });
        assert_eq!(
            extract_collection(&wrapped),
            Some(COLL),
            "{name}: post-processed plan must expose its collection"
        );
    }
}

/// A plan cut at or before the clone's source time keeps its cut, pinned
/// or not. A later cut, or a live read, reads at the source time.
#[test]
fn a_stricter_plan_cut_survives_the_clone_ceiling() {
    let pinned = SystemTimeScope::Pinned {
        ordinal: nodedb_types::ms_to_ordinal_upper(100),
        cut_marker: 2,
    };
    assert_eq!(rewrite_system_time(Some(200), pinned).unwrap(), pinned);
    assert_eq!(
        rewrite_system_time(Some(200), SystemTimeScope::AsOf(150)).unwrap(),
        SystemTimeScope::AsOf(150)
    );
    assert_eq!(
        rewrite_system_time(Some(50), pinned).unwrap(),
        SystemTimeScope::AsOf(50)
    );
    assert_eq!(
        rewrite_system_time(Some(50), SystemTimeScope::Current).unwrap(),
        SystemTimeScope::AsOf(50)
    );
    assert_eq!(rewrite_system_time(None, pinned).unwrap(), pinned);
    assert!(rewrite_system_time(Some(50), SystemTimeScope::AllVersions).is_err());
}

/// A pinned cut inside the millisecond after the clone's source time
/// reads past the source time, so the source time caps it.
#[test]
fn a_pinned_cut_past_the_ceiling_ordinal_reads_at_the_ceiling() {
    let pinned = SystemTimeScope::Pinned {
        ordinal: nodedb_types::ms_to_ordinal_upper(100) + 5,
        cut_marker: 0,
    };
    assert_eq!(
        rewrite_system_time(Some(100), pinned).unwrap(),
        SystemTimeScope::AsOf(100)
    );
    let at_ceiling = SystemTimeScope::Pinned {
        ordinal: nodedb_types::ms_to_ordinal_upper(100),
        cut_marker: 0,
    };
    assert_eq!(
        rewrite_system_time(Some(100), at_ceiling).unwrap(),
        at_ceiling
    );
}
