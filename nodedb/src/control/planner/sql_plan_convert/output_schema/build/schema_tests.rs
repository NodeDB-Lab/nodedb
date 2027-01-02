use super::super::fixtures::{FailingCatalog, NoCatalog, TypedCatalog, metrics_column, scan_plan};
use super::build_output_schema;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::DdlColType;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types::{HybridSearchPlan, RecursiveValuePlan, SqlPlan, TextSearchPlan};
use nodedb_sql::types_expr::SqlExpr;
#[test]
fn union_takes_schema_from_first_input() {
    let plans = vec![SqlPlan::Union {
        inputs: vec![
            scan_plan("a", vec![Projection::Column("id".to_string())]),
            scan_plan("b", vec![Projection::Column("other".to_string())]),
        ],
        distinct: false,
    }];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_eq!(schema.columns.len(), 1);
    assert_eq!(schema.columns[0].display_name, "id");
}

#[test]
fn recursive_value_columns_map_to_text_output_columns() {
    let plans = vec![SqlPlan::RecursiveValue(RecursiveValuePlan {
        cte_name: "c".to_string(),
        columns: vec!["n".to_string()],
        init_exprs: vec!["1".to_string()],
        step_exprs: vec!["n + 1".to_string()],
        condition: None,
        max_depth: 100,
        distinct: false,
    })];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_eq!(schema.columns.len(), 1);
    assert_eq!(schema.columns[0].display_name, "n");
    assert_eq!(schema.columns[0].lookup_key, "n");
    assert_eq!(schema.columns[0].ty, DdlColType::Text);
    assert!(!schema.is_star);
}

/// Shared projection for the leaf-variant tests below: a bare `id`
/// column plus a computed `dist` alias.
fn id_and_dist_projection() -> Vec<Projection> {
    vec![
        Projection::Column("id".to_string()),
        Projection::Computed {
            expr: SqlExpr::Wildcard,
            alias: "dist".to_string(),
        },
    ]
}

fn assert_id_and_dist_schema(schema: &OutputSchema) {
    assert_eq!(schema.columns.len(), 2);
    assert_eq!(schema.columns[0].display_name, "id");
    assert_eq!(schema.columns[0].lookup_key, "id");
    assert_eq!(schema.columns[0].ty, DdlColType::Text);
    assert_eq!(schema.columns[1].display_name, "dist");
    assert_eq!(schema.columns[1].lookup_key, "dist");
    assert_eq!(schema.columns[1].ty, DdlColType::Text);
    assert!(!schema.is_star);
}

#[test]
fn point_get_uses_its_own_projection() {
    let plans = vec![SqlPlan::PointGet {
        collection: "users".to_string(),
        alias: None,
        engine: nodedb_sql::types::query::EngineType::DocumentSchemaless,
        key_column: "id".to_string(),
        key_value: nodedb_sql::types_expr::SqlValue::Null,
        projection: id_and_dist_projection(),
    }];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_id_and_dist_schema(&schema);
}

#[test]
fn vector_search_uses_its_own_projection() {
    let plans = vec![SqlPlan::VectorSearch {
        collection: "docs".to_string(),
        field: "embedding".to_string(),
        query_vector: vec![0.0, 1.0],
        top_k: Some(10),
        ef_search: 64,
        metric: Some(nodedb_sql::types::DistanceMetric::L2),
        filters: Vec::new(),
        array_prefilter: None,
        index_prefilter: None,
        ann_options: nodedb_sql::types::VectorAnnOptions::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        pk_prefilter: None,
        projection: id_and_dist_projection(),
        temporal: nodedb_sql::TemporalScope::default(),
    }];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_id_and_dist_schema(&schema);
}

#[test]
fn hybrid_search_uses_its_own_projection() {
    let plans = vec![SqlPlan::HybridSearch(HybridSearchPlan {
        collection: "docs".to_string(),
        vector_field: "emb".to_string(),
        query_vector: vec![0.0, 1.0],
        text_field: None,
        query_text: "hello".to_string(),
        filters: Vec::new(),
        top_k: 10,
        ef_search: 64,
        rrf_k: (60.0, 60.0),
        mode: nodedb_types::text_search::QueryMode::Or,
        fuzzy: false,
        score_alias: None,
        projection: id_and_dist_projection(),
        temporal: nodedb_sql::TemporalScope::default(),
    })];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_id_and_dist_schema(&schema);
}

#[test]
fn text_search_uses_its_own_projection() {
    let plans = vec![SqlPlan::TextSearch(TextSearchPlan {
        collection: "docs".to_string(),
        shape: nodedb_sql::types::TextSearchShape::Match {
            field: None,
            query: nodedb_sql::types::FtsQuery::Plain {
                text: "hello".to_string(),
                fuzzy: false,
            },
            mode: nodedb_types::text_search::QueryMode::Or,
            top_k: Some(10),
        },
        filters: Vec::new(),
        scores: Vec::new(),
        projection: id_and_dist_projection(),
        temporal: nodedb_sql::TemporalScope::default(),
    })];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_id_and_dist_schema(&schema);
}

/// A catalog lookup error reaches the caller. Read as "no collection",
/// it renders the identity under `id` and types every column `Text`.
#[test]
fn a_catalog_error_is_returned_not_swallowed() {
    let plans = vec![scan_plan("items", vec![Projection::Star])];
    let err = build_output_schema(
        &plans,
        &FailingCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect_err("a catalog error is returned");
    assert!(
        matches!(err, nodedb_sql::SqlError::RetryableSchemaChanged { .. }),
        "{err:?}"
    );
}

/// Computed column projections retain catalog types. Boolean comparisons use Bool.
#[test]
fn computed_projection_types_resolve_against_catalog() {
    let projection = vec![
        Projection::Computed {
            expr: metrics_column("n"),
            alias: "aliased_n".to_string(),
        },
        Projection::Computed {
            expr: SqlExpr::BinaryOp {
                left: Box::new(metrics_column("n")),
                op: nodedb_sql::types_expr::BinaryOp::Gt,
                right: Box::new(SqlExpr::Literal(nodedb_sql::types_expr::SqlValue::Int(0))),
            },
            alias: "positive".to_string(),
        },
    ];
    let plans = vec![scan_plan("metrics", projection)];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    assert_eq!(schema.columns.len(), 2);
    // Bare-column-passthrough computed expr -> the column's catalog type.
    assert_eq!(schema.columns[0].display_name, "aliased_n");
    assert_eq!(schema.columns[0].lookup_key, "aliased_n");
    assert_eq!(schema.columns[0].ty, DdlColType::Int8);
    // Boolean comparison expression -> Bool.
    assert_eq!(schema.columns[1].display_name, "positive");
    assert_eq!(schema.columns[1].ty, DdlColType::Bool);
}

fn columns(names: &[&str]) -> Vec<Projection> {
    names
        .iter()
        .map(|name| Projection::Column((*name).to_string()))
        .collect()
}

fn types_of(schema: &OutputSchema) -> Vec<DdlColType> {
    schema.columns.iter().map(|c| c.ty).collect()
}

/// A column read through a CTE carries the type its definition body
/// announces. A later definition reads an earlier one with its types.
#[test]
fn a_cte_reference_takes_its_body_types() {
    let plans = vec![SqlPlan::Cte(nodedb_sql::types::CtePlan {
        definitions: vec![
            (
                "c".to_string(),
                scan_plan("metrics", columns(&["n", "amount", "region"])),
            ),
            ("d".to_string(), scan_plan("c", columns(&["amount", "n"]))),
        ],
        outer: Box::new(scan_plan("d", columns(&["n", "amount"]))),
    })];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    assert_eq!(types_of(&schema), [DdlColType::Int8, DdlColType::Float8]);
    assert_eq!(schema.declared_key, None);
}

/// A star over two tails over a read with no SELECT list, the shape of
/// `DISTINCT ON`, keeps the collection's declared column order.
#[test]
fn a_star_over_whole_row_tails_keeps_the_declared_order() {
    let tail = |input: SqlPlan| SqlPlan::Subquery {
        input: Box::new(input),
        filters: Vec::new(),
        projection: vec![Projection::Star],
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };
    let plans = vec![tail(tail(scan_plan("metrics", Vec::new())))];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    let names: Vec<&str> = schema
        .columns
        .iter()
        .map(|c| c.display_name.as_str())
        .collect();
    assert_eq!(names, ["region", "n", "amount"]);
    assert!(schema.is_star && schema.star.expanded, "{schema:?}");
}

/// A post-processor tail types its projection from the body it reads.
#[test]
fn a_subquery_tail_takes_its_body_types() {
    let plans = vec![SqlPlan::Subquery {
        input: Box::new(scan_plan("metrics", columns(&["n", "region"]))),
        filters: Vec::new(),
        projection: vec![
            Projection::Column("region".to_string()),
            Projection::Computed {
                expr: metrics_column("n"),
                alias: "count".to_string(),
            },
        ],
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    }];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    assert_eq!(types_of(&schema), [DdlColType::Text, DdlColType::Int8]);
}

#[test]
fn qualified_column_of_schemaless_join_side_stays_text() {
    use nodedb_sql::types::JoinType;
    use nodedb_sql::types::collection::ColumnInfo;
    use nodedb_sql::types::query::EngineType;
    use nodedb_sql::types_expr::SqlDataType;

    struct MixedJoinCatalog;

    impl nodedb_sql::catalog::SqlCatalog for MixedJoinCatalog {
        fn get_collection(
            &self,
            _database_id: nodedb_types::DatabaseId,
            name: &str,
        ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::catalog::SqlCatalogError>
        {
            let (engine, columns) = match name {
                "events" => (
                    EngineType::DocumentStrict,
                    vec![
                        ColumnInfo {
                            name: "id".to_string(),
                            data_type: SqlDataType::Int64,
                            nullable: true,
                            is_primary_key: false,
                            default: None,
                            raw_type: None,
                            int_width: None,
                            float_width: None,
                        },
                        ColumnInfo {
                            name: "score".to_string(),
                            data_type: SqlDataType::Int64,
                            nullable: true,
                            is_primary_key: false,
                            default: None,
                            raw_type: None,
                            int_width: None,
                            float_width: None,
                        },
                    ],
                ),
                "hosts" => (EngineType::DocumentSchemaless, Vec::new()),
                _ => return Ok(None),
            };
            Ok(Some(nodedb_sql::types::CollectionInfo {
                name: name.to_string(),
                engine,
                columns,
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(engine),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    let side_scan = |collection: &str, alias: &str, engine: EngineType| SqlPlan::Scan {
        collection: collection.to_string(),
        alias: Some(alias.to_string()),
        engine,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::temporal::TemporalScope::default(),
    };

    let plans = vec![SqlPlan::Join {
        left: Box::new(side_scan("events", "e", EngineType::DocumentStrict)),
        right: Box::new(side_scan("hosts", "h", EngineType::DocumentSchemaless)),
        on: vec![("e.id".to_string(), "h.id".to_string())],
        join_type: JoinType::Inner,
        condition: None,
        limit: None,
        projection: vec![
            Projection::Column("h.score".to_string()),
            Projection::Column("e.score".to_string()),
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: Some("h".to_string()),
                    name: "score".to_string(),
                },
                alias: "host_score".to_string(),
            },
        ],
        filters: Vec::new(),
    }];

    let schema = build_output_schema(
        &plans,
        &MixedJoinCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    assert_eq!(
        types_of(&schema),
        [DdlColType::Text, DdlColType::Int8, DdlColType::Text]
    );
}

#[test]
fn vector_and_schemaless_cte_star_keeps_inner_select_order_without_unlisted_keys() {
    use crate::control::server::response_shape::star_layout::StarReach;

    let vector_body = SqlPlan::VectorSearch {
        collection: "ve".to_string(),
        field: "embedding".to_string(),
        query_vector: vec![1.0, 0.0, 0.1],
        top_k: Some(6),
        ef_search: 64,
        metric: Some(nodedb_sql::types::DistanceMetric::Cosine),
        filters: Vec::new(),
        array_prefilter: None,
        index_prefilter: None,
        ann_options: nodedb_sql::types::VectorAnnOptions::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        pk_prefilter: None,
        projection: columns(&["id", "g", "n", "s", "b"]),
        temporal: nodedb_sql::TemporalScope::default(),
    };
    let outer = scan_plan(
        "t",
        vec![
            Projection::QualifiedStar("t".to_string()),
            Projection::Computed {
                expr: SqlExpr::Wildcard,
                alias: "upper".to_string(),
            },
        ],
    );
    let plans = vec![SqlPlan::Cte(nodedb_sql::types::CtePlan {
        definitions: vec![("t".to_string(), vector_body)],
        outer: Box::new(outer.clone()),
    })];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("vector CTE star schema");
    let names: Vec<&str> = schema
        .columns
        .iter()
        .map(|c| c.display_name.as_str())
        .collect();
    assert_eq!(names, ["id", "g", "n", "s", "b", "upper"]);
    assert!(schema.is_star && schema.star.expanded, "{schema:?}");
    assert_eq!(schema.star.spans[0].reach, StarReach::Sides(Vec::new()));

    // Schemaless derived table with an explicit SELECT list keeps its order.
    let sl_plans = vec![SqlPlan::Cte(nodedb_sql::types::CtePlan {
        definitions: vec![(
            "t".to_string(),
            scan_plan("loose", columns(&["s", "n", "id"])),
        )],
        outer: Box::new(outer.clone()),
    })];
    let sl_schema = build_output_schema(
        &sl_plans,
        &NoCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schemaless explicit CTE star schema");
    let sl_names: Vec<&str> = sl_schema
        .columns
        .iter()
        .map(|c| c.display_name.as_str())
        .collect();
    assert_eq!(sl_names, ["s", "n", "id", "upper"]);
    assert!(
        sl_schema.is_star && sl_schema.star.expanded,
        "{sl_schema:?}"
    );
    assert_eq!(sl_schema.star.spans[0].reach, StarReach::Sides(Vec::new()));

    // Schemaless derived table with `SELECT *` stays open so rows decide keys.
    let open_plans = vec![SqlPlan::Cte(nodedb_sql::types::CtePlan {
        definitions: vec![("t".to_string(), scan_plan("loose", vec![Projection::Star]))],
        outer: Box::new(outer),
    })];
    let open_schema = build_output_schema(
        &open_plans,
        &NoCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schemaless star CTE schema");
    assert!(
        open_schema.is_star && !open_schema.star.expanded,
        "{open_schema:?}"
    );
}
