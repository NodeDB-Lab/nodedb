use super::*;
use nodedb_physical::physical_plan::{
    DocumentOp, ExchangeMode, ExchangeOp, LateralOnSubquery, LateralOnTest, SetOpKind,
};
use nodedb_types::vector_distance::DistanceMetric;
use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

fn qc(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::new(7), name)
}

fn doc_scan(name: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Scan {
        collection: qc(name),
        limit: 10,
        offset: 0,
        sort_keys: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    })
}

#[test]
fn collector_finds_right_side_join_and_nested_collections() {
    let hash_join = PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: qc("orders"),
        right_collection: qc("clone_users"),
        left_alias: None,
        right_alias: None,
        on: vec![("user_id".into(), "id".into())],
        join_type: "inner".into(),
        limit: 0,
        projection: Vec::new(),
        computed_projection: Vec::new(),
        join_filters: Vec::new(),
        post_filters: Vec::new(),
        left_input: Some(Box::new(doc_scan("orders"))),
        right_input: Some(Box::new(PhysicalPlan::Query(QueryOp::Exchange(
            ExchangeOp {
                child: Box::new(doc_scan("clone_users")),
                mode: ExchangeMode::Gather {
                    as_aggregate: false,
                },
            },
        )))),
        left_bitmap: None,
        right_bitmap: Some(Box::new(doc_scan("bitmap_src"))),
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters: Vec::new(),
        right_scan_filters: Vec::new(),
        left_rows: Default::default(),
        right_rows: Default::default(),
    });
    assert_eq!(
        collect_plan_collections(&hash_join),
        vec!["7/orders", "7/clone_users", "7/bitmap_src"]
    );
    assert!(plan_reads_cloned_collection(&hash_join, "7/clone_users"));

    let lateral = PhysicalPlan::Query(QueryOp::LateralTopK {
        outer_plan: Box::new(doc_scan("outer_t")),
        outer_alias: "o".into(),
        inner_collection: qc("inner_t"),
        inner_filters: Vec::new(),
        inner_rls_filters: Vec::new(),
        inner_order_by: Vec::new(),
        inner_limit: 1,
        inner_computed: Vec::new(),
        correlation_keys: Vec::new(),
        lateral_alias: "l".into(),
        projection: Vec::new(),
        join_filters: Vec::new(),
        on_subqueries: vec![LateralOnSubquery {
            plan: Box::new(doc_scan("subq_t")),
            keys: Vec::new(),
            test: LateralOnTest::Semi,
            filters: Vec::new(),
        }],
        left_join: true,
        inner_system_time: SystemTimeScope::Current,
    });
    assert_eq!(
        collect_plan_collections(&lateral),
        vec!["7/outer_t", "7/inner_t", "7/subq_t"]
    );
    assert!(plan_reads_cloned_collection(&lateral, "7/subq_t"));

    let set_op = PhysicalPlan::Query(QueryOp::SetOp {
        inputs: vec![
            doc_scan("left_u"),
            PhysicalPlan::Vector(VectorOp::Search {
                collection: qc("vecs"),
                query_vector: vec![1.0],
                top_k: Some(5),
                ef_search: 10,
                metric: Some(DistanceMetric::L2),
                filter_bitmap: None,
                field_name: String::new(),
                rls_filters: Vec::new(),
                filters: Vec::new(),
                inline_prefilter_plan: Some(Box::new(doc_scan("vec_clone_filter"))),
                ann_options: nodedb_types::VectorAnnOptions::default(),
                skip_payload_fetch: false,
                payload_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
            }),
        ],
        op: SetOpKind::UnionAll,
        columns: Vec::new(),
        computed: Vec::new(),
    });
    assert_eq!(
        collect_plan_collections(&set_op),
        vec!["7/left_u", "7/vecs", "7/vec_clone_filter"]
    );
    assert!(plan_reads_cloned_collection(&set_op, "7/vec_clone_filter"));
}
