use super::refuse_row_scoped_search_functions;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::types::query::EngineType;
use crate::types::query::Projection;
use crate::types::{Filter, FilterExpr, SqlPlan};
use crate::types_expr::SqlExpr;
use crate::types_expr::SqlValue;

fn call(name: &str) -> SqlExpr {
    SqlExpr::Function {
        name: name.into(),
        args: vec![
            SqlExpr::Column {
                table: None,
                name: "body".into(),
            },
            SqlExpr::Literal(SqlValue::String("rust".into())),
        ],
        distinct: false,
    }
}

fn scan(projection: Vec<Projection>, filters: Vec<Filter>) -> SqlPlan {
    SqlPlan::Scan {
        collection: "docs".into(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        filters,
        projection,
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: Default::default(),
    }
}

fn check(plan: &SqlPlan) -> Result<()> {
    refuse_row_scoped_search_functions(plan, &FunctionRegistry::new())
}

#[test]
fn a_score_in_a_scan_projection_is_refused() {
    let plan = scan(
        vec![Projection::Computed {
            expr: call("bm25_score"),
            alias: "s".into(),
        }],
        Vec::new(),
    );
    assert_eq!(
        check(&plan),
        Err(SqlError::SearchFunctionOutsideSearch {
            name: "bm25_score".into()
        })
    );
}

#[test]
fn a_match_nested_in_a_scan_filter_is_refused() {
    let nested = SqlExpr::BinaryOp {
        left: Box::new(call("text_match")),
        op: crate::types_expr::BinaryOp::Or,
        right: Box::new(SqlExpr::Literal(SqlValue::Bool(false))),
    };
    let plan = scan(
        Vec::new(),
        vec![Filter {
            expr: FilterExpr::Expr(nested),
        }],
    );
    assert!(matches!(
        check(&plan),
        Err(SqlError::SearchFunctionOutsideSearch { .. })
    ));
}

#[test]
fn row_scalars_in_a_scan_pass() {
    let plan = scan(
        vec![
            Projection::Computed {
                expr: call("vector_distance"),
                alias: "d".into(),
            },
            Projection::Computed {
                expr: call("doc_get"),
                alias: "g".into(),
            },
        ],
        Vec::new(),
    );
    assert_eq!(check(&plan), Ok(()));
}

/// A text search that scores `rust` in every document under alias `s`.
fn text_search(projection: Vec<Projection>) -> SqlPlan {
    SqlPlan::TextSearch(crate::types::TextSearchPlan {
        collection: "docs".into(),
        shape: crate::types::TextSearchShape::Match {
            field: None,
            query: crate::fts_types::FtsQuery::Plain {
                text: "rust".into(),
                fuzzy: true,
            },
            mode: nodedb_types::text_search::QueryMode::And,
            top_k: Some(10),
        },
        filters: Vec::new(),
        scores: vec![crate::types::TextScoreColumn {
            field: None,
            query: "rust".into(),
            mode: nodedb_types::text_search::QueryMode::And,
            fuzzy: true,
            alias: "s".into(),
        }],
        projection,
        temporal: crate::temporal::TemporalScope::default(),
    })
}

#[test]
fn a_search_plan_projection_serves_its_score() {
    let plan = text_search(vec![Projection::Computed {
        expr: call("bm25_score"),
        alias: "s".into(),
    }]);
    assert_eq!(check(&plan), Ok(()));
}

#[test]
fn a_match_in_a_text_search_filter_is_refused() {
    let SqlPlan::TextSearch(mut search) = text_search(Vec::new()) else {
        unreachable!("text_search builds a TextSearch plan");
    };
    search.filters.push(Filter {
        expr: FilterExpr::Expr(call("text_match")),
    });
    assert!(matches!(
        check(&SqlPlan::TextSearch(search)),
        Err(SqlError::SearchFunctionOutsideSearch { .. })
    ));
}

#[test]
fn search_function_in_join_aggregate_and_subquery_non_projection_clauses_is_refused() {
    let join_with_search = SqlPlan::Join {
        left: Box::new(text_search(Vec::new())),
        right: Box::new(scan(Vec::new(), Vec::new())),
        on: vec![("id".into(), "id".into())],
        join_type: crate::types::JoinType::Inner,
        condition: Some(call("text_match")),
        limit: None,
        projection: Vec::new(),
        filters: Vec::new(),
    };
    assert!(matches!(
        check(&join_with_search),
        Err(SqlError::SearchFunctionOutsideSearch { .. })
    ));

    let agg_with_search = SqlPlan::Aggregate {
        input: Box::new(text_search(Vec::new())),
        group_by: vec![call("bm25_score")],
        group_by_aliases: Vec::new(),
        output_order: Vec::new(),
        aggregates: Vec::new(),
        having: Vec::new(),
        limit: usize::MAX,
        grouping_sets: None,
        sort_keys: Vec::new(),
    };
    assert!(matches!(
        check(&agg_with_search),
        Err(SqlError::SearchFunctionOutsideSearch { .. })
    ));

    let subq_filter_with_search = SqlPlan::Subquery {
        input: Box::new(text_search(Vec::new())),
        filters: vec![Filter {
            expr: FilterExpr::Expr(call("text_match")),
        }],
        projection: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };
    assert!(matches!(
        check(&subq_filter_with_search),
        Err(SqlError::SearchFunctionOutsideSearch { .. })
    ));
}

fn subquery_over(
    input: SqlPlan,
    filters: Vec<Filter>,
    projection: Vec<Projection>,
    window_functions: Vec<crate::types::WindowSpec>,
    sort_keys: Vec<crate::types::SortKey>,
) -> SqlPlan {
    SqlPlan::Subquery {
        input: Box::new(input),
        filters,
        projection,
        window_functions,
        sort_keys,
        offset: 0,
        distinct: false,
        limit: None,
    }
}

#[test]
fn a_subquery_tail_reading_lowered_search_score_columns_passes() {
    let plan = subquery_over(
        text_search(Vec::new()),
        Vec::new(),
        vec![
            Projection::Column("s".into()),
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: None,
                    name: "s".into(),
                },
                alias: "score_copy".into(),
            },
        ],
        Vec::new(),
        vec![crate::types::SortKey {
            expr: SqlExpr::Column {
                table: None,
                name: "s".into(),
            },
            ascending: false,
            nulls_first: true,
        }],
    );
    assert_eq!(check(&plan), Ok(()));
}

#[test]
fn a_subquery_tail_over_a_search_plan_checks_its_own_expressions() {
    let filter_plan = subquery_over(
        text_search(Vec::new()),
        vec![Filter {
            expr: FilterExpr::Expr(call("text_match")),
        }],
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    let proj_plan = subquery_over(
        text_search(Vec::new()),
        Vec::new(),
        vec![Projection::Computed {
            expr: call("bm25_score"),
            alias: "s".into(),
        }],
        Vec::new(),
        Vec::new(),
    );
    let win_plan = subquery_over(
        text_search(Vec::new()),
        Vec::new(),
        Vec::new(),
        vec![crate::types::WindowSpec {
            function: "sum".into(),
            args: vec![call("bm25_score")],
            partition_by: Vec::new(),
            order_by: Vec::new(),
            alias: "w".into(),
            frame: Default::default(),
        }],
        Vec::new(),
    );
    let sort_plan = subquery_over(
        text_search(Vec::new()),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        vec![crate::types::SortKey {
            expr: call("bm25_score"),
            ascending: false,
            nulls_first: true,
        }],
    );

    for plan in [filter_plan, proj_plan, win_plan, sort_plan] {
        assert!(
            matches!(
                check(&plan),
                Err(SqlError::SearchFunctionOutsideSearch { .. })
            ),
            "expected SearchFunctionOutsideSearch: {plan:?}"
        );
    }
}

#[test]
fn join_over_a_search_plan_checks_condition_projection_and_filters() {
    let make_join =
        |condition: Option<SqlExpr>, projection: Vec<Projection>, filters: Vec<Filter>| {
            SqlPlan::Join {
                left: Box::new(text_search(Vec::new())),
                right: Box::new(scan(Vec::new(), Vec::new())),
                on: Vec::new(),
                join_type: crate::types::JoinType::Inner,
                condition,
                limit: None,
                projection,
                filters,
            }
        };
    let cases = [
        make_join(Some(call("text_match")), Vec::new(), Vec::new()),
        make_join(
            None,
            vec![Projection::Computed {
                expr: call("bm25_score"),
                alias: "s".into(),
            }],
            Vec::new(),
        ),
        make_join(
            None,
            Vec::new(),
            vec![Filter {
                expr: FilterExpr::Expr(call("text_match")),
            }],
        ),
    ];
    for plan in cases {
        assert!(
            matches!(
                check(&plan),
                Err(SqlError::SearchFunctionOutsideSearch { .. })
            ),
            "expected SearchFunctionOutsideSearch: {plan:?}"
        );
    }
}

#[test]
fn aggregate_over_a_search_plan_checks_its_own_expressions() {
    let make_agg = |group_by: Vec<SqlExpr>,
                    aggregates: Vec<crate::types::AggregateExpr>,
                    having: Vec<Filter>,
                    sort_keys: Vec<crate::types::SortKey>| {
        SqlPlan::Aggregate {
            input: Box::new(text_search(Vec::new())),
            group_by,
            group_by_aliases: Vec::new(),
            output_order: Vec::new(),
            aggregates,
            having,
            limit: 10,
            grouping_sets: None,
            sort_keys,
        }
    };
    let cases = [
        make_agg(vec![call("bm25_score")], Vec::new(), Vec::new(), Vec::new()),
        make_agg(
            Vec::new(),
            vec![crate::types::AggregateExpr {
                function: "sum".into(),
                args: vec![call("bm25_score")],
                alias: "total".into(),
                distinct: false,
                grouping_col_index: None,
                filter_text: None,
                arg_text: None,
            }],
            Vec::new(),
            Vec::new(),
        ),
        make_agg(
            Vec::new(),
            Vec::new(),
            vec![Filter {
                expr: FilterExpr::Expr(call("text_match")),
            }],
            Vec::new(),
        ),
        make_agg(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![crate::types::SortKey {
                expr: call("bm25_score"),
                ascending: false,
                nulls_first: true,
            }],
        ),
    ];
    for plan in cases {
        assert!(
            matches!(
                check(&plan),
                Err(SqlError::SearchFunctionOutsideSearch { .. })
            ),
            "expected SearchFunctionOutsideSearch: {plan:?}"
        );
    }
}

#[test]
fn lateral_plans_over_a_search_plan_check_projection() {
    let proj = vec![Projection::Computed {
        expr: call("bm25_score"),
        alias: "s".into(),
    }];
    let top_k = SqlPlan::LateralTopK(crate::types::LateralTopKPlan {
        outer: Box::new(text_search(Vec::new())),
        outer_alias: None,
        inner_collection: "orders".into(),
        inner_projection: Vec::new(),
        inner_filters: Vec::new(),
        inner_order_by: Vec::new(),
        inner_limit: 1,
        correlation_keys: Vec::new(),
        lateral_alias: "x".into(),
        projection: proj.clone(),
        join_filters: Vec::new(),
        on_subqueries: Vec::new(),
        left_join: false,
        temporal: Default::default(),
    });
    let lateral_loop = SqlPlan::LateralLoop(crate::types::LateralLoopPlan {
        outer: Box::new(text_search(Vec::new())),
        outer_alias: None,
        inner: Box::new(scan(Vec::new(), Vec::new())),
        correlation_predicates: Vec::new(),
        lateral_alias: "x".into(),
        projection: proj,
        outer_row_cap: 100,
        join_filters: Vec::new(),
        on_subqueries: Vec::new(),
        left_join: false,
    });
    for plan in [top_k, lateral_loop] {
        assert!(
            matches!(
                check(&plan),
                Err(SqlError::SearchFunctionOutsideSearch { .. })
            ),
            "expected SearchFunctionOutsideSearch: {plan:?}"
        );
    }
}
