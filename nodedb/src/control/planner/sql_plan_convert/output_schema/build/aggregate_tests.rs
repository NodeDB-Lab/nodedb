use super::super::fixtures::{NoCatalog, TypedCatalog, agg_expr, metrics_column, scan_plan};
use super::super::schema::build_output_schema;
use crate::control::server::response_shape::types::DdlColType;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types_expr::SqlExpr;
#[test]
fn aggregate_outputs_group_keys_then_aggregates_in_order() {
    use nodedb_sql::types::query::AggregateExpr;

    let plans = vec![SqlPlan::Aggregate {
        input: Box::new(scan_plan("orders", vec![])),
        group_by: vec![SqlExpr::Column {
            table: None,
            name: "status".to_string(),
        }],
        // `SELECT status AS state ...` — the group-key output name is the
        // SELECT-list alias.
        group_by_aliases: vec![Some("state".to_string())],
        // Empty output_order exercises the group-keys-first fallback.
        output_order: Vec::new(),
        aggregates: vec![
            AggregateExpr {
                function: "sum".to_string(),
                args: vec![SqlExpr::Column {
                    table: None,
                    name: "x".to_string(),
                }],
                alias: "total".to_string(),
                distinct: false,
                grouping_col_index: None,
                filter_text: None,
                arg_text: None,
            },
            AggregateExpr {
                function: "count".to_string(),
                args: vec![SqlExpr::Wildcard],
                alias: "count(*)".to_string(),
                distinct: false,
                grouping_col_index: None,
                filter_text: None,
                arg_text: None,
            },
        ],
        having: Vec::new(),
        limit: 0,
        grouping_sets: None,
        sort_keys: Vec::new(),
    }];

    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_eq!(schema.columns.len(), 3);
    // An aliased group key shows and reads its alias: the aggregate
    // renames the key to it in every result row.
    assert_eq!(schema.columns[0].display_name, "state");
    assert_eq!(schema.columns[0].lookup_key, "state");
    assert_eq!(schema.columns[1].display_name, "total");
    assert_eq!(schema.columns[1].lookup_key, "total");
    // sum(x) stays TEXT here because this test has no catalog, so the
    // argument's numeric type is unresolvable and falls back to TEXT.
    assert_eq!(schema.columns[1].ty, DdlColType::Text);
    assert_eq!(schema.columns[2].display_name, "count(*)");
    assert_eq!(schema.columns[2].lookup_key, "count(*)");
    // count(*) is always Postgres bigint (Int8), independent of catalog.
    assert_eq!(schema.columns[2].ty, DdlColType::Int8);
    assert!(!schema.is_star);
}

/// Group keys and aggregate arguments retain catalog types. Computed keys remain Text.
#[test]
fn aggregate_types_resolve_against_catalog() {
    let plans = vec![SqlPlan::Aggregate {
        input: Box::new(scan_plan("metrics", vec![])),
        group_by: vec![metrics_column("region")],
        group_by_aliases: vec![None],
        output_order: Vec::new(),
        aggregates: vec![
            agg_expr("count", vec![SqlExpr::Wildcard], "count(*)"),
            agg_expr("min", vec![metrics_column("n")], "min_n"),
            agg_expr("sum", vec![metrics_column("amount")], "sum_amount"),
            agg_expr("sum", vec![metrics_column("n")], "sum_n"),
        ],
        having: Vec::new(),
        limit: 0,
        grouping_sets: None,
        sort_keys: Vec::new(),
    }];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    // group-keys-first fallback (empty output_order): region, then aggs.
    assert_eq!(schema.columns.len(), 5);
    // GROUP BY text column -> the text column's catalog type.
    assert_eq!(schema.columns[0].display_name, "region");
    assert_eq!(schema.columns[0].ty, DdlColType::Text);
    // COUNT(*) -> Int8 (Postgres bigint).
    assert_eq!(schema.columns[1].display_name, "count(*)");
    assert_eq!(schema.columns[1].ty, DdlColType::Int8);
    // MIN(int_col) preserves the integer input type.
    assert_eq!(schema.columns[2].display_name, "min_n");
    assert_eq!(schema.columns[2].ty, DdlColType::Int8);
    // SUM(float_col) -> Float8.
    assert_eq!(schema.columns[3].display_name, "sum_amount");
    assert_eq!(schema.columns[3].ty, DdlColType::Float8);
    // SUM(bigint_col) -> Numeric, as PostgreSQL's sum(int8).
    assert_eq!(schema.columns[4].display_name, "sum_n");
    assert_eq!(schema.columns[4].ty, DdlColType::Numeric);
}

fn timeseries_scan(
    output: Vec<nodedb_sql::types::TimeseriesAggOutput>,
) -> nodedb_sql::types::TimeseriesScanPlan {
    nodedb_sql::types::TimeseriesScanPlan {
        collection: "metrics".to_string(),
        alias: None,
        time_range: (i64::MIN, i64::MAX),
        bucket_interval_ms: 3_600_000,
        group_by: vec!["region".to_string()],
        aggregates: vec![agg_expr("avg", vec![metrics_column("amount")], "mean")],
        filters: Vec::new(),
        having: Vec::new(),
        projection: Vec::new(),
        gap_fill: String::new(),
        limit: usize::MAX,
        sort_keys: Vec::new(),
        tiered: false,
        temporal: nodedb_sql::temporal::TemporalScope::default(),
        output,
        group_keys: Vec::new(),
    }
}

/// A native grouped timeseries scan announces SELECT-list order and
/// aliases. Each column reads its own name, which the encoder writes, and
/// takes the generic aggregate's type.
#[test]
fn timeseries_scan_follows_select_list_order_and_aliases() {
    use nodedb_sql::types::TimeseriesAggOutput;
    let plans = vec![SqlPlan::TimeseriesScan(timeseries_scan(vec![
        TimeseriesAggOutput::Aggregate(0),
        TimeseriesAggOutput::Bucket {
            alias: Some("b".to_string()),
            source: Some("n".to_string()),
        },
        TimeseriesAggOutput::GroupColumn {
            name: "region".to_string(),
            alias: Some("r".to_string()),
        },
    ]))];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    let shape: Vec<(&str, &str, DdlColType)> = schema
        .columns
        .iter()
        .map(|c| (c.display_name.as_str(), c.lookup_key.as_str(), c.ty))
        .collect();
    assert_eq!(
        shape,
        [
            ("mean", "mean", DdlColType::Float8),
            ("b", "b", DdlColType::Int8),
            ("r", "r", DdlColType::Text),
        ]
    );
}

/// With no recorded order the scan announces its encoder's order: the
/// bucket, each GROUP BY column, then each aggregate.
#[test]
fn timeseries_scan_without_select_list_uses_encoder_order() {
    let plans = vec![SqlPlan::TimeseriesScan(timeseries_scan(Vec::new()))];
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
    assert_eq!(names, ["bucket", "region", "mean"]);
}

/// The generic aggregate over a timeseries scan types its columns from
/// the scanned collection.
#[test]
fn aggregate_over_a_timeseries_scan_takes_catalog_types() {
    let plans = vec![SqlPlan::Aggregate {
        input: Box::new(SqlPlan::TimeseriesScan(timeseries_scan(Vec::new()))),
        group_by: vec![metrics_column("region")],
        group_by_aliases: vec![None],
        output_order: Vec::new(),
        aggregates: vec![agg_expr("avg", vec![metrics_column("amount")], "mean")],
        having: Vec::new(),
        limit: 0,
        grouping_sets: None,
        sort_keys: Vec::new(),
    }];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    assert_eq!(schema.columns[1].display_name, "mean");
    assert_eq!(schema.columns[1].ty, DdlColType::Float8);
}

/// A computed GROUP BY key (`UPPER(region)`) is not a bare column, so it
/// defaults to Text.
#[test]
fn computed_group_by_key_is_text() {
    let upper = SqlExpr::Function {
        name: "upper".to_string(),
        args: vec![metrics_column("region")],
        distinct: false,
    };
    let plans = vec![SqlPlan::Aggregate {
        input: Box::new(scan_plan("metrics", vec![])),
        group_by: vec![upper],
        group_by_aliases: vec![Some("u".to_string())],
        output_order: Vec::new(),
        aggregates: Vec::new(),
        having: Vec::new(),
        limit: 0,
        grouping_sets: None,
        sort_keys: Vec::new(),
    }];
    let schema = build_output_schema(
        &plans,
        &TypedCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        None,
    )
    .expect("schema derives");
    assert_eq!(schema.columns.len(), 1);
    assert_eq!(schema.columns[0].display_name, "u");
    assert_eq!(schema.columns[0].ty, DdlColType::Text);
}

#[test]
fn coalesce_over_aggregate_subquery_preserves_timestamp_type() {
    use nodedb_sql::catalog::{SqlCatalog, SqlCatalogError};
    use nodedb_sql::types::collection::ColumnInfo;
    use nodedb_sql::types::query::{AggOutputSlot, EngineType, Projection};
    use nodedb_sql::types_expr::{SqlDataType, SqlValue};

    struct TsCatalog;
    impl SqlCatalog for TsCatalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> Result<Option<nodedb_sql::types::CollectionInfo>, SqlCatalogError> {
            if name != "events" {
                return Ok(None);
            }
            Ok(Some(nodedb_sql::types::CollectionInfo {
                name: "events".to_string(),
                engine: EngineType::DocumentStrict,
                columns: vec![ColumnInfo {
                    name: "ts".to_string(),
                    data_type: SqlDataType::Timestamp,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                }],
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    let agg_plan = SqlPlan::Aggregate {
        input: Box::new(scan_plan("events", vec![])),
        group_by: Vec::new(),
        group_by_aliases: Vec::new(),
        output_order: vec![AggOutputSlot::Aggregate(0)],
        aggregates: vec![agg_expr("max", vec![metrics_column("ts")], "max(ts)")],
        having: Vec::new(),
        limit: 0,
        grouping_sets: None,
        sort_keys: Vec::new(),
    };
    let tail = SqlPlan::Subquery {
        input: Box::new(agg_plan),
        filters: Vec::new(),
        projection: vec![Projection::Computed {
            expr: SqlExpr::Function {
                name: "coalesce".to_string(),
                args: vec![
                    SqlExpr::Column {
                        table: None,
                        name: "max(ts)".to_string(),
                    },
                    SqlExpr::Literal(SqlValue::Timestamp(
                        nodedb_types::NdbDateTime::from_unix_micros(0),
                    )),
                ],
                distinct: false,
            },
            alias: "coalesce(max(ts), '1970-01-01')".to_string(),
        }],
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };

    let schema = build_output_schema(&[tail], &TsCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_eq!(schema.columns.len(), 1);
    assert_eq!(schema.columns[0].ty, DdlColType::Timestamp);
}
