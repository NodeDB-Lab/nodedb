use super::super::projection::{extract_computed_columns, extract_projection_names};
use super::super::spec::agg_expr_to_spec;
use nodedb_sql::types::{AggregateExpr, BinaryOp, Projection, SqlExpr, SqlValue, WindowSpec};

#[test]
fn aggregate_spec_preserves_alias_and_case_expression() {
    let agg = AggregateExpr {
        function: "sum".into(),
        args: vec![SqlExpr::Case {
            operand: None,
            when_then: vec![(
                SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Column {
                        table: None,
                        name: "category".into(),
                    }),
                    op: BinaryOp::Eq,
                    right: Box::new(SqlExpr::Literal(SqlValue::String("tools".into()))),
                },
                SqlExpr::Literal(SqlValue::Int(1)),
            )],
            else_expr: Some(Box::new(SqlExpr::Literal(SqlValue::Int(0)))),
        }],
        alias: "tools_count".into(),
        distinct: false,
        grouping_col_index: None,
        filter_text: None,
        arg_text: None,
    };

    let spec = agg_expr_to_spec(&agg).expect("sum is a generic aggregate");

    assert_eq!(spec.function, "sum");
    assert_eq!(spec.alias, "sum(*)");
    assert_eq!(spec.user_alias.as_deref(), Some("tools_count"));
    assert_eq!(spec.field, "*");
    assert!(matches!(
        spec.expr,
        Some(crate::bridge::expr_eval::SqlExpr::Case { .. })
    ));
}

#[test]
fn window_aliases_stay_in_projection_and_out_of_computed_columns() {
    let projection = vec![
        Projection::Column("name".into()),
        Projection::Computed {
            expr: SqlExpr::Function {
                name: "row_number".into(),
                args: Vec::new(),
                distinct: false,
            },
            alias: "rn".into(),
        },
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: "age".into(),
            },
            alias: "age_copy".into(),
        },
    ];
    let window_functions = vec![WindowSpec {
        function: "row_number".into(),
        args: Vec::new(),
        partition_by: Vec::new(),
        order_by: Vec::new(),
        alias: "rn".into(),
        frame: Default::default(),
    }];

    assert_eq!(
        extract_projection_names(&projection, &window_functions),
        vec!["name".to_string(), "rn".to_string()]
    );

    let computed_bytes = extract_computed_columns(&projection, &window_functions, false)
        .expect("serialize computed");
    let computed: Vec<crate::bridge::expr_eval::ComputedColumn> =
        zerompk::from_msgpack(&computed_bytes).expect("deserialize computed");

    assert_eq!(computed.len(), 1);
    assert_eq!(computed[0].alias, "age_copy");
}

fn plain_agg(function: &str) -> AggregateExpr {
    AggregateExpr {
        function: function.into(),
        args: vec![SqlExpr::Column {
            table: None,
            name: "v".into(),
        }],
        alias: format!("{function}(v)"),
        distinct: false,
        grouping_col_index: None,
        filter_text: None,
        arg_text: None,
    }
}

/// A function with no generic accumulator is refused, never counted.
#[test]
fn function_without_generic_accumulator_is_refused() {
    for function in ["ts_percentile", "ts_correlate", "approx_count"] {
        assert!(
            agg_expr_to_spec(&plain_agg(function)).is_err(),
            "{function} must be refused"
        );
    }
    assert!(agg_expr_to_spec(&plain_agg("ts_stddev")).is_ok());
}

/// GROUPING() the planner did not resolve to a key is refused.
#[test]
fn unresolved_grouping_is_refused() {
    let mut agg = plain_agg("grouping");
    assert!(agg_expr_to_spec(&agg).is_err());
    agg.grouping_col_index = Some(1);
    let spec = agg_expr_to_spec(&agg).expect("resolved grouping");
    assert_eq!(spec.field, "1");
}

/// A parameterized aggregate carries its constant to the Data Plane in
/// the typed `param`, beside the plain field: `approx_percentile(v, 0.9)`
/// once shipped only `v`, and the Data Plane answered the median.
#[test]
fn a_parameterized_aggregate_carries_its_constant() {
    use nodedb_physical::physical_plan::AggregateParam;
    let column = SqlExpr::Column {
        table: None,
        name: "v".into(),
    };
    let with_param = |function: &str, param: SqlExpr| {
        let mut agg = plain_agg(function);
        agg.args = vec![column.clone(), param];
        agg_expr_to_spec(&agg)
    };

    let spec = with_param("approx_percentile", SqlExpr::Literal(SqlValue::Float(0.9)))
        .expect("percentile");
    assert_eq!(spec.field, "v");
    assert_eq!(
        spec.param,
        Some(AggregateParam::Percentile { fraction: 0.9 })
    );

    let spec = with_param("approx_topk", SqlExpr::Literal(SqlValue::Int(3))).expect("topk");
    assert_eq!(spec.field, "v");
    assert_eq!(spec.param, Some(AggregateParam::TopK { k: 3 }));

    assert_eq!(
        agg_expr_to_spec(&plain_agg("sum")).expect("sum").param,
        None
    );

    for (function, param) in [
        ("approx_topk", column.clone()),
        ("approx_topk", SqlExpr::Literal(SqlValue::Int(0))),
        ("approx_topk", SqlExpr::Literal(SqlValue::Float(2.5))),
        ("approx_percentile", SqlExpr::Literal(SqlValue::Float(1.5))),
    ] {
        assert!(
            with_param(function, param.clone()).is_err(),
            "{function} with {param:?} must be refused"
        );
    }
}

#[test]
fn non_default_database_cost_model_reads_raw_stats_and_selects_shuffle() {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp, QueryOp};
    use nodedb_sql::TemporalScope;
    use nodedb_sql::planner::aggregate::AGGREGATE_NO_LIMIT;
    use nodedb_sql::types::{EngineType, SqlPlan};

    use super::{ConvertAggregateParams, convert_aggregate};
    use crate::bridge::envelope::PhysicalPlan;
    use crate::control::planner::sql_plan_convert::{ConvertContext, PlanningPurpose};
    use crate::control::security::catalog::column_stats::StoredColumnStats;
    use crate::control::security::credential::CredentialStore;
    use crate::types::{DatabaseId, TenantId};

    let credentials = Arc::new(CredentialStore::new().expect("in-memory credential store"));
    credentials
        .catalog()
        .put_column_stats(&StoredColumnStats {
            database_id: 2,
            tenant_id: 1,
            collection: "events".into(),
            column: "user_id".into(),
            row_count: 50_000,
            null_count: 0,
            distinct_count: 25_000,
            min_value: None,
            max_value: None,
            avg_value_len: None,
            analyzed_at: 1,
        })
        .expect("store column stats");

    let ctx = ConvertContext {
        purpose: PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: Some(credentials),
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
        database_id: DatabaseId::new(2),
        tenant_id: TenantId::new(1),
    };

    let input = SqlPlan::Scan {
        collection: "events".into(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        filters: Vec::new(),
        projection: vec![Projection::Column("user_id".into())],
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: TemporalScope::default(),
    };
    let group_by = [SqlExpr::Column {
        table: None,
        name: "user_id".into(),
    }];
    let aggregates = [AggregateExpr {
        function: "count".into(),
        args: vec![SqlExpr::Wildcard],
        alias: "count(*)".into(),
        distinct: false,
        grouping_col_index: None,
        filter_text: None,
        arg_text: None,
    }];

    let tasks = convert_aggregate(ConvertAggregateParams {
        input: &input,
        group_by: &group_by,
        aggregates: &aggregates,
        having: &[],
        limit: AGGREGATE_NO_LIMIT,
        grouping_sets: None,
        sort_keys: &[],
        group_by_aliases: &[None],
        tenant_id: TenantId::new(1),
        ctx: &ctx,
    })
    .expect("convert_aggregate succeeds");

    assert_eq!(tasks.len(), 1);
    assert!(matches!(
        tasks[0].plan,
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            mode: ExchangeMode::ShuffleAggregate { .. },
            ..
        }))
    ));
}
