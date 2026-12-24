// SPDX-License-Identifier: Apache-2.0

//! The SELECT body's clauses over a LATERAL join reach the plan.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::types::plan::referenced_columns;
use crate::types::*;

const TOP_K_FROM: &str = "FROM users u, LATERAL (SELECT o.amount FROM orders o \
                          WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x";

/// The outer scan of a LATERAL plan, looked through any tail.
fn outer_scan_filters(plan: &SqlPlan) -> &[Filter] {
    match plan {
        SqlPlan::Subquery { input, .. } => outer_scan_filters(input),
        SqlPlan::LateralTopK(LateralTopKPlan { outer, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { outer, .. }) => match outer.as_ref() {
            SqlPlan::Scan { filters, .. } => filters,
            other => panic!("expected an outer Scan, got {other:?}"),
        },
        other => panic!("expected a LATERAL plan, got {other:?}"),
    }
}

#[test]
fn an_outer_only_conjunct_filters_the_outer_scan() {
    for sql in [
        format!("SELECT x.amount {TOP_K_FROM} WHERE u.id = 'u1'"),
        "SELECT x.amount FROM users u JOIN LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x ON true WHERE u.id = 'u1'"
            .to_string(),
    ] {
        let plan = plan_select_sql(&sql);
        assert!(matches!(plan, SqlPlan::LateralTopK(_)), "{sql}: {plan:?}");
        assert_eq!(outer_scan_filters(&plan).len(), 1, "{sql}: {plan:?}");
    }
}

#[test]
fn a_conjunct_over_the_lateral_relation_filters_the_merged_rows() {
    let plan = plan_select_sql(&format!(
        "SELECT x.amount {TOP_K_FROM} WHERE u.id = 'u1' AND x.amount > 5"
    ));
    let SqlPlan::Subquery { filters, input, .. } = &plan else {
        panic!("expected a tail, got {plan:?}");
    };
    assert_eq!(filters.len(), 1, "{plan:?}");
    assert!(
        matches!(input.as_ref(), SqlPlan::LateralTopK(_)),
        "{plan:?}"
    );
    assert_eq!(outer_scan_filters(&plan).len(), 1, "{plan:?}");
}

#[test]
fn distinct_and_an_evaluated_entry_take_a_tail() {
    let plan = plan_select_sql(&format!("SELECT DISTINCT x.amount {TOP_K_FROM}"));
    assert!(
        matches!(plan, SqlPlan::Subquery { distinct: true, .. }),
        "{plan:?}"
    );
    let plan = plan_select_sql(&format!("SELECT x.amount * 2 AS d {TOP_K_FROM}"));
    assert!(matches!(plan, SqlPlan::Subquery { .. }), "{plan:?}");
}

#[test]
fn an_aggregate_reads_the_merged_rows() {
    let plan = plan_select_sql(&format!("SELECT count(*) AS n {TOP_K_FROM}"));
    let SqlPlan::Aggregate { input, .. } = &plan else {
        panic!("expected an aggregate, got {plan:?}");
    };
    assert!(
        matches!(input.as_ref(), SqlPlan::LateralTopK(_)),
        "{plan:?}"
    );
}

#[test]
fn an_outer_order_by_sorts_the_tail() {
    let plan = plan_select_sql(&format!(
        "SELECT x.amount {TOP_K_FROM} WHERE x.amount > 5 ORDER BY u.id LIMIT 2 OFFSET 1"
    ));
    let SqlPlan::Subquery {
        sort_keys,
        limit,
        offset,
        input,
        ..
    } = &plan
    else {
        panic!("expected a tail, got {plan:?}");
    };
    assert_eq!(sort_keys.len(), 1, "{plan:?}");
    assert_eq!((*limit, *offset), (Some(2), 1), "{plan:?}");
    assert!(
        matches!(input.as_ref(), SqlPlan::LateralTopK(_)),
        "{plan:?}"
    );
}

#[test]
fn an_evaluated_inner_entry_is_planned() {
    let plan = plan_select_sql(
        "SELECT x.dbl FROM users u, LATERAL (SELECT o.amount * 2 AS dbl FROM orders o \
         WHERE o.cust_id = u.id ORDER BY dbl DESC LIMIT 1) x",
    );
    // The renamed entry takes a tail over the lateral rows.
    let SqlPlan::Subquery { input, .. } = &plan else {
        panic!("expected a tail, got {plan:?}");
    };
    let SqlPlan::LateralTopK(top_k) = input.as_ref() else {
        panic!("expected LateralTopK, got {plan:?}");
    };
    assert!(
        top_k
            .inner_projection
            .iter()
            .any(|p| matches!(p, Projection::Computed { alias, .. } if alias == "dbl")),
        "{plan:?}"
    );
    // The inner ORDER BY on the alias sorts by its expression.
    assert!(
        matches!(top_k.inner_order_by[0].expr, SqlExpr::BinaryOp { .. }),
        "{plan:?}"
    );
}

/// An equi-correlated inner list with an evaluated entry and no LIMIT keeps
/// the hash join. An entry that reads an outer column takes the loop.
#[test]
fn an_evaluated_inner_entry_without_limit_keeps_the_hash_join() {
    let plan = plan_select_sql(
        "SELECT x.dbl FROM users u, LATERAL (SELECT o.amount * 2 AS dbl FROM orders o \
         WHERE o.cust_id = u.id) x",
    );
    // A tail over the join applies the SELECT list to the merged rows.
    assert!(
        matches!(&plan, SqlPlan::Subquery { input, .. } if matches!(**input, SqlPlan::Join { .. })),
        "{plan:?}"
    );
    let plan = plan_select_sql(
        "SELECT x.t FROM users u, LATERAL (SELECT o.amount + u.bonus AS t FROM orders o \
         WHERE o.cust_id = u.id) x",
    );
    assert!(
        matches!(&plan, SqlPlan::Subquery { input, .. } if matches!(**input, SqlPlan::LateralLoop(_))),
        "{plan:?}"
    );
}

/// A loop's inner scan keeps the subquery's ORDER BY and LIMIT.
#[test]
fn a_loop_inner_scan_keeps_its_order_and_limit() {
    let plan = plan_select_sql(
        "SELECT x.amount FROM users u JOIN LATERAL (SELECT o.amount FROM orders o \
         WHERE o.amount > u.floor ORDER BY o.amount DESC LIMIT 2) x ON true",
    );
    let SqlPlan::LateralLoop(lateral_loop) = &plan else {
        panic!("expected LateralLoop, got {plan:?}");
    };
    let SqlPlan::Scan {
        sort_keys, limit, ..
    } = lateral_loop.inner.as_ref()
    else {
        panic!("expected an inner Scan, got {plan:?}");
    };
    assert_eq!(sort_keys.len(), 1, "{plan:?}");
    assert_eq!(*limit, Some(2), "{plan:?}");
}

#[test]
fn a_left_lateral_on_predicate_joins_each_outer_row() {
    let plan = plan_select_sql(
        "SELECT x.amount FROM users u LEFT JOIN LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id ORDER BY o.amount LIMIT 1) x ON x.amount > 5",
    );
    let SqlPlan::LateralTopK(top_k) = &plan else {
        panic!("expected LateralTopK, got {plan:?}");
    };
    assert!(top_k.left_join, "{plan:?}");
    assert_eq!(top_k.join_filters.len(), 1, "{plan:?}");
}

#[test]
fn a_lateral_before_another_join_feeds_it() {
    let plan = plan_select_sql(
        "SELECT p.v FROM users u JOIN LATERAL (SELECT o.k FROM orders o \
         WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x ON true \
         JOIN user_prefs p ON p.user_id = u.id",
    );
    let SqlPlan::Join { left, .. } = &plan else {
        panic!("expected a join, got {plan:?}");
    };
    assert!(matches!(left.as_ref(), SqlPlan::LateralTopK(_)), "{plan:?}");
}

#[test]
fn a_where_subquery_over_a_lateral_plans_a_semi_join() {
    let plan = plan_select_sql(&format!(
        "SELECT x.amount {TOP_K_FROM} WHERE u.id IN (SELECT p.user_id FROM user_prefs p)"
    ));
    fn holds_semi_join(plan: &SqlPlan) -> bool {
        if let SqlPlan::Join { join_type, .. } = plan {
            return *join_type == JoinType::Semi;
        }
        if let SqlPlan::Subquery { input, .. } = plan {
            return holds_semi_join(input);
        }
        false
    }
    assert!(holds_semi_join(&plan), "{plan:?}");
}

#[test]
fn distinct_on_over_a_lateral_ranks_each_group() {
    let plan = plan_select_sql(&format!(
        "SELECT DISTINCT ON (u.id) u.id, x.amount {TOP_K_FROM} ORDER BY u.id, x.amount"
    ));
    let SqlPlan::Subquery { input, filters, .. } = &plan else {
        panic!("expected a tail, got {plan:?}");
    };
    assert_eq!(filters.len(), 1, "{plan:?}");
    assert!(
        matches!(input.as_ref(), SqlPlan::Subquery { window_functions, .. } if window_functions.len() == 1),
        "{plan:?}"
    );
}

#[test]
fn a_semi_lateral_is_a_syntax_error() {
    let error = try_plan_select_sql(
        "SELECT x.amount FROM users u SEMI JOIN LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id ORDER BY o.amount LIMIT 1) x ON true",
    );
    assert!(
        matches!(
            error,
            Err(crate::error::SqlError::Parse { .. })
                | Err(crate::error::SqlError::Unsupported { .. })
        ),
        "{error:?}"
    );
}

/// A computed ORDER BY key over a narrowing SELECT list keeps every merged
/// field in the body and sorts in the tail, which projects the list.
#[test]
fn a_computed_sort_key_sorts_in_a_merged_row_tail() {
    let plan = plan_select_sql(&format!(
        "SELECT x.amount {TOP_K_FROM} ORDER BY x.amount * -1 LIMIT 1"
    ));
    let SqlPlan::Subquery {
        input,
        sort_keys,
        limit,
        projection,
        ..
    } = &plan
    else {
        panic!("expected a tail, got {plan:?}");
    };
    assert_eq!(sort_keys.len(), 1, "{plan:?}");
    assert_eq!(*limit, Some(1), "{plan:?}");
    assert_eq!(projection.len(), 1, "{plan:?}");
    let SqlPlan::LateralTopK(top_k) = input.as_ref() else {
        panic!("expected LateralTopK, got {plan:?}");
    };
    assert!(top_k.projection.is_empty(), "{plan:?}");
}

/// The name the plan gives outer column `relation.column`.
fn outer_column(qualified: &str) -> String {
    nodedb_query::working_field::lateral_outer_name(qualified)
}

/// An inner sort key names inner columns unqualified and each outer column
/// under the marked outer qualifier, so the join binds the outer row's value.
#[test]
fn an_inner_sort_key_keeps_its_outer_qualifier() {
    let plan = plan_select_sql(
        "SELECT x.amount FROM users u, LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id ORDER BY abs(o.amount - u.target), u.target LIMIT 1) x",
    );
    let SqlPlan::LateralTopK(top_k) = &plan else {
        panic!("expected LateralTopK, got {plan:?}");
    };
    let keys: Vec<Vec<String>> = top_k
        .inner_order_by
        .iter()
        .map(|key| referenced_columns(&key.expr))
        .collect();
    assert_eq!(
        keys,
        vec![
            vec!["amount".to_string(), outer_column("u.target")],
            vec![outer_column("u.target")],
        ],
        "{plan:?}"
    );
}

/// The loop's inner scan carries the same key naming.
#[test]
fn a_loop_inner_sort_key_keeps_its_outer_qualifier() {
    let plan = plan_select_sql(
        "SELECT x.amount FROM users u JOIN LATERAL (SELECT o.amount FROM orders o \
         WHERE o.amount > 0 ORDER BY abs(o.amount - u.target), u.target LIMIT 1) x ON true",
    );
    let SqlPlan::LateralLoop(lateral_loop) = &plan else {
        panic!("expected LateralLoop, got {plan:?}");
    };
    let SqlPlan::Scan { sort_keys, .. } = lateral_loop.inner.as_ref() else {
        panic!("expected an inner Scan, got {plan:?}");
    };
    let keys: Vec<Vec<String>> = sort_keys
        .iter()
        .map(|key| referenced_columns(&key.expr))
        .collect();
    assert_eq!(
        keys,
        vec![
            vec!["amount".to_string(), outer_column("u.target")],
            vec![outer_column("u.target")],
        ],
        "{plan:?}"
    );
}

/// A RIGHT or FULL LATERAL subquery that reads a relation before it is
/// SQLSTATE `42P10`, with PostgreSQL's message and DETAIL line. One that
/// reads none joins as a derived table.
#[test]
fn a_right_or_full_lateral_reference_is_an_invalid_column_reference() {
    for kind in ["RIGHT", "RIGHT OUTER", "FULL", "FULL OUTER"] {
        let sql = format!(
            "SELECT u.id FROM users u {kind} JOIN LATERAL (SELECT o.amount FROM orders o \
             WHERE o.cust_id = u.id) x ON true"
        );
        let error = match try_plan_select_sql(&sql) {
            Ok(plan) => panic!("{sql}: expected a refusal, got {plan:?}"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            crate::error::SqlError::InvalidColumnReference {
                detail: "invalid reference to FROM-clause entry for table \"u\"".into(),
                secondary: Some(
                    "The combined JOIN type must be INNER or LEFT for a LATERAL reference.".into()
                ),
            },
            "{sql}"
        );
        let uncorrelated = format!(
            "SELECT u.id, x.cust_id FROM users u {kind} JOIN LATERAL (SELECT o.cust_id \
             FROM orders o) x ON x.cust_id = u.id"
        );
        let plan =
            try_plan_select_sql(&uncorrelated).unwrap_or_else(|e| panic!("{uncorrelated}: {e:?}"));
        // The subquery joins as a derived table: a CTE side of a plain join.
        let rendered = format!("{plan:?}");
        assert!(
            rendered.contains("Join {") && rendered.contains("Cte("),
            "{uncorrelated}: {plan:?}"
        );
    }
}

/// A RIGHT or FULL LATERAL reference to the left side is refused wherever
/// the subquery reads it: WHERE, SELECT list or ORDER BY, qualified or
/// bare. A bare name binds to the left side when the subquery's own strict
/// relation lacks the column.
#[test]
fn every_right_or_full_lateral_reference_is_refused() {
    for kind in ["RIGHT", "FULL"] {
        for body in [
            "SELECT * FROM articles b WHERE b.views = a.views",
            "SELECT b.views, a.title FROM articles b",
            "SELECT b.views FROM articles b ORDER BY a.views LIMIT 1",
        ] {
            let sql = format!("SELECT * FROM articles a {kind} JOIN LATERAL ({body}) s ON true");
            let error = try_plan_select_sql(&sql);
            assert!(
                matches!(
                    &error,
                    Err(crate::error::SqlError::InvalidColumnReference { detail, .. })
                        if detail == "invalid reference to FROM-clause entry for table \"a\""
                ),
                "{sql}: {error:?}"
            );
        }
        let bare = format!(
            "SELECT * FROM users u {kind} JOIN LATERAL (SELECT b.views FROM articles b \
             WHERE b.title = name) s ON true"
        );
        let error = try_plan_select_sql(&bare);
        assert!(
            matches!(
                &error,
                Err(crate::error::SqlError::InvalidColumnReference { detail, .. })
                    if detail == "invalid reference to FROM-clause entry for table \"u\""
            ),
            "{bare}: {error:?}"
        );
        let uncorrelated = format!(
            "SELECT * FROM articles a {kind} JOIN LATERAL (SELECT * FROM articles b \
             WHERE b.views > 1) s ON s.id = a.id"
        );
        let plan =
            try_plan_select_sql(&uncorrelated).unwrap_or_else(|e| panic!("{uncorrelated}: {e:?}"));
        let rendered = format!("{plan:?}");
        assert!(
            rendered.contains("Join {") && rendered.contains("Cte("),
            "{uncorrelated}: {plan:?}"
        );
    }
}

#[test]
fn outer_to_outer_predicate_in_lateral_becomes_residual_loop_filter() {
    // Regression: `u.id = g.user_id` pairs two outer relations and must not
    // synthesize a fake inner correlation key `"user_id"`. It stays in the
    // inner scan's residual filters inside a LateralLoop so the executor
    // binds both outer operands per outer row.
    let plan = plan_select_sql(
        "SELECT u.id, x.amount FROM users u JOIN tags g ON g.user_id = u.id \
         JOIN LATERAL (SELECT o.amount FROM orders o WHERE u.id = g.user_id LIMIT 1) x ON true",
    );
    let SqlPlan::LateralLoop(lateral_loop) = &plan else {
        panic!("expected LateralLoop, got {plan:?}");
    };
    assert!(
        lateral_loop.correlation_predicates.is_empty(),
        "outer-to-outer equality must not become a correlation key: {lateral_loop:?}"
    );
    let SqlPlan::Scan { filters, .. } = lateral_loop.inner.as_ref() else {
        panic!("expected inner Scan, got {lateral_loop:?}");
    };
    assert_eq!(
        filters.len(),
        1,
        "outer-to-outer filter must remain on inner scan"
    );
    assert!(
        matches!(
            &filters[0].expr,
            FilterExpr::Expr(SqlExpr::BinaryOp {
                left,
                op: BinaryOp::Eq,
                right,
            }) if matches!(
                left.as_ref(),
                SqlExpr::Column { table: Some(lt), name: ln }
                    if *lt == outer_column("u") && ln == "id"
            ) && matches!(
                right.as_ref(),
                SqlExpr::Column { table: Some(rt), name: rn }
                    if *rt == outer_column("g") && rn == "user_id"
            )
        ),
        "expected outer-to-outer filter over u.id = g.user_id, got {filters:?}"
    );

    // Same for mixed equi-correlation + outer-to-outer predicate.
    let mixed = plan_select_sql(
        "SELECT u.id, x.amount FROM users u JOIN tags g ON g.user_id = u.id \
         JOIN LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id AND u.id = g.user_id LIMIT 1) x ON true",
    );
    let SqlPlan::LateralLoop(mixed_loop) = &mixed else {
        panic!("expected LateralLoop for mixed outer filter, got {mixed:?}");
    };
    assert_eq!(
        mixed_loop.correlation_predicates,
        vec![("cust_id".to_string(), "u.id".to_string())]
    );
    let SqlPlan::Scan { filters, .. } = mixed_loop.inner.as_ref() else {
        panic!("expected inner Scan, got {mixed_loop:?}");
    };
    assert_eq!(filters.len(), 1);
    assert!(
        matches!(
            &filters[0].expr,
            FilterExpr::Expr(SqlExpr::BinaryOp {
                left,
                op: BinaryOp::Eq,
                right,
            }) if matches!(
                left.as_ref(),
                SqlExpr::Column { table: Some(lt), name: ln }
                    if *lt == outer_column("u") && ln == "id"
            ) && matches!(
                right.as_ref(),
                SqlExpr::Column { table: Some(rt), name: rn }
                    if *rt == outer_column("g") && rn == "user_id"
            )
        ),
        "expected outer-to-outer filter over u.id = g.user_id, got {filters:?}"
    );
}

#[test]
fn strict_inner_unknown_column_in_lateral_correlation_is_rejected() {
    let err = try_plan_select_sql(
        "SELECT u.id, x.views FROM users u JOIN LATERAL \
         (SELECT a.views FROM articles a WHERE a.nonexistent = u.id LIMIT 1) x ON true",
    )
    .unwrap_err();
    assert!(
        matches!(err, crate::error::SqlError::UnknownColumn { ref column, .. } if column == "nonexistent"),
        "expected UnknownColumn for a.nonexistent, got {err:?}"
    );
}
