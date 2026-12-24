use super::*;
use nodedb_sql::types::SqlExpr;
use nodedb_sql::types::{Projection, WindowSpec};

fn bare_ctx() -> ConvertContext {
    ConvertContext {
        purpose: crate::control::planner::sql_plan_convert::PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 8 * 1024 * 1024,
        shuffle_agg_threshold: 10_000,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: crate::types::TenantId::new(0),
    }
}

#[test]
fn convert_truncate_routes_kv_to_kv_op_with_restart_flag() {
    let tasks = convert_truncate(
        "kvc",
        EngineType::KeyValue,
        true,
        TenantId::new(1),
        &bare_ctx(),
    )
    .expect("kv truncate converts");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Kv(KvOp::Truncate {
            collection,
            restart_identity,
        }) => {
            assert_eq!(collection.as_str(), "kvc");
            assert!(*restart_identity);
        }
        other => panic!("expected KvOp::Truncate, got {other:?}"),
    }
}

#[test]
fn convert_truncate_routes_document_engines_to_document_op() {
    for engine in [EngineType::DocumentSchemaless, EngineType::DocumentStrict] {
        let tasks = convert_truncate("docs", engine, false, TenantId::new(1), &bare_ctx())
            .expect("document truncate converts");
        assert!(
            matches!(
                &tasks[0].plan,
                PhysicalPlan::Document(DocumentOp::Truncate { .. })
            ),
            "{engine:?} must lower to DocumentOp::Truncate, got {:?}",
            tasks[0].plan
        );
    }
}

/// A `crdt = true` document collection truncates through the CRDT write
/// path, so its Loro rows leave with the projection.
#[test]
fn convert_truncate_routes_a_crdt_collection_to_the_crdt_op() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = crate::control::security::credential::CredentialStore::open(
        &dir.path().join("system.redb"),
    )
    .expect("open credential store");
    let mut stored =
        crate::control::security::catalog::StoredCollection::stamped_for_test(0, "notes", "o");
    stored.crdt = true;
    store
        .catalog()
        .put_collection(crate::types::DatabaseId::DEFAULT, &stored)
        .expect("put crdt collection");
    let ctx = ConvertContext {
        credentials: Some(std::sync::Arc::new(store)),
        ..bare_ctx()
    };
    for engine in [EngineType::DocumentSchemaless, EngineType::DocumentStrict] {
        let tasks = convert_truncate("notes", engine, true, TenantId::new(0), &ctx)
            .expect("crdt truncate converts");
        match &tasks[0].plan {
            PhysicalPlan::Crdt(CrdtOp::DocTruncate {
                collection,
                restart_identity,
                ..
            }) => {
                assert_eq!(collection.as_str(), "notes");
                assert!(*restart_identity);
            }
            other => panic!("{engine:?} must lower to CrdtOp::DocTruncate, got {other:?}"),
        }
    }
}

#[test]
fn convert_truncate_routes_columnar_and_spatial_to_columnar_op() {
    for engine in [EngineType::Columnar, EngineType::Spatial] {
        let tasks = convert_truncate("c", engine, true, TenantId::new(1), &bare_ctx())
            .expect("columnar-family truncate converts");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Columnar(ColumnarOp::Truncate {
                collection,
                restart_identity,
                ..
            }) => {
                assert_eq!(collection.as_str(), "c");
                assert!(*restart_identity, "{engine:?} must carry restart_identity");
            }
            other => panic!("{engine:?} must lower to ColumnarOp::Truncate, got {other:?}"),
        }
    }
}

#[test]
fn convert_truncate_routes_timeseries_to_timeseries_op() {
    let tasks = convert_truncate(
        "ts",
        EngineType::Timeseries,
        false,
        TenantId::new(1),
        &bare_ctx(),
    )
    .expect("timeseries truncate converts");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection,
            restart_identity,
        }) => {
            assert_eq!(collection.as_str(), "ts");
            assert!(!*restart_identity);
        }
        other => panic!("expected TimeseriesOp::Truncate, got {other:?}"),
    }
}

#[test]
fn convert_truncate_on_array_is_an_internal_error() {
    let err = convert_truncate(
        "arr",
        EngineType::Array,
        false,
        TenantId::new(1),
        &bare_ctx(),
    )
    .expect_err("array never reaches conversion");
    assert!(matches!(err, crate::Error::Internal { .. }), "got {err:?}");
}

/// The text search under the tail, looked up through a gather.
fn search_top_k(plan: &PhysicalPlan) -> usize {
    match plan {
        PhysicalPlan::Query(QueryOp::Exchange(exchange)) => search_top_k(&exchange.child),
        PhysicalPlan::Text(TextOp::Search { top_k, .. }) => *top_k,
        other => panic!("expected a text search body, got {other:?}"),
    }
}

/// `WHERE text_match(body, q) ORDER BY bm25_score(body, q) DESC LIMIT 3
/// OFFSET 2`: the search under the tail ranks only the 5 rows the tail
/// can return.
#[test]
fn a_text_match_sorted_by_its_own_score_takes_the_tail_limit() {
    use nodedb_sql::fts_types::FtsQuery;
    use nodedb_sql::types::{TextScoreColumn, TextSearchPlan, TextSearchShape};
    use nodedb_types::text_search::QueryMode;

    let score = |query: &str| TextScoreColumn {
        field: Some("body".into()),
        query: query.into(),
        mode: QueryMode::And,
        fuzzy: false,
        alias: "score".into(),
    };
    let wrapped = |score_query: &str, ascending: bool| SqlPlan::Subquery {
        input: Box::new(SqlPlan::TextSearch(TextSearchPlan {
            collection: "docs".into(),
            shape: TextSearchShape::Match {
                field: Some("body".into()),
                query: FtsQuery::Plain {
                    text: "rust db".into(),
                    fuzzy: false,
                },
                mode: QueryMode::And,
                top_k: None,
            },
            filters: Vec::new(),
            scores: vec![score(score_query)],
            projection: Vec::new(),
            temporal: nodedb_sql::TemporalScope::default(),
        })),
        filters: Vec::new(),
        projection: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: vec![SortKey {
            expr: SqlExpr::Column {
                table: None,
                name: "score".into(),
            },
            ascending,
            nulls_first: ascending,
        }],
        offset: 2,
        distinct: false,
        limit: Some(3),
    };
    let body_top_k = |plan: &SqlPlan| {
        let tasks = convert_one(plan, TenantId::new(1), &bare_ctx()).expect("converts");
        match &tasks[0].plan {
            PhysicalPlan::Query(QueryOp::PostProcess { input, .. }) => search_top_k(input),
            other => panic!("expected a post-processing tail, got {other:?}"),
        }
    };

    assert_eq!(body_top_k(&wrapped("rust db", false)), 5);
    // An ascending sort, or a score of another query, keeps every match.
    assert_eq!(body_top_k(&wrapped("rust db", true)), usize::MAX);
    assert_eq!(body_top_k(&wrapped("rust", false)), usize::MAX);
}

/// A positional key of a set operation's tail reads the first branch's row
/// key, which the converter alone knows.
#[test]
fn a_set_tail_sorts_by_the_first_branch_row_key() {
    let catalog = super::super::output_schema::NoCollectionCatalog;
    let plan = nodedb_sql::plan_sql("SELECT 1 AS v UNION SELECT 2 ORDER BY 1", &catalog)
        .expect("plans")
        .remove(0);
    let tasks = convert_one(&plan, TenantId::new(1), &bare_ctx()).expect("converts");
    let PhysicalPlan::Query(QueryOp::PostProcess {
        input, sort_keys, ..
    }) = &tasks[0].plan
    else {
        panic!("expected PostProcess, got {:?}", tasks[0].plan);
    };
    assert!(matches!(
        **input,
        PhysicalPlan::Query(QueryOp::SetOp { .. })
    ));
    assert!(
        matches!(&sort_keys[0].expr, nodedb_query::expr::SqlExpr::Column(name) if name == "v"),
        "{sort_keys:?}"
    );
}

/// The tail prunes the value of a window call inside an expression, and keeps
/// the value of a whole window item. Mutation: keep every spec's alias.
#[test]
fn the_tail_projection_drops_a_lifted_window_value() {
    let spec = |alias: &str| WindowSpec {
        function: "row_number".into(),
        args: Vec::new(),
        partition_by: Vec::new(),
        order_by: Vec::new(),
        alias: alias.into(),
        frame: Default::default(),
    };
    let key = "\0\0window_1_0";
    assert!(nodedb_sql::planner::window::is_window_value_key(key));
    let projection = [
        Projection::Column("g".into()),
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: key.into(),
            },
            alias: "z".into(),
        },
    ];
    let names =
        lower_subquery_projection(&projection, &[spec(key), spec("rn")], false).expect("lowers");
    assert_eq!(names, ["g", "z", "rn"]);
}

#[test]
fn lower_subquery_projection_preserves_colliding_column_source_keys() {
    let join_proj = vec![
        Projection::Computed {
            expr: SqlExpr::Column {
                table: Some("o".into()),
                name: "id".into(),
            },
            alias: "id".into(),
        },
        Projection::Computed {
            expr: SqlExpr::Column {
                table: Some("a".into()),
                name: "id".into(),
            },
            alias: "id".into(),
        },
    ];
    assert_eq!(
        lower_subquery_projection(&join_proj, &[], true).expect("join projection"),
        vec!["o.id", "a.id"]
    );

    let single_proj = vec![
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: "a".into(),
            },
            alias: "x".into(),
        },
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: "b".into(),
            },
            alias: "x".into(),
        },
    ];
    assert_eq!(
        lower_subquery_projection(&single_proj, &[], false).expect("single projection"),
        vec!["a", "b"]
    );
}
