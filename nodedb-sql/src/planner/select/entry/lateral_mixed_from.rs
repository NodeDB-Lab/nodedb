// SPDX-License-Identifier: Apache-2.0

//! A comma LATERAL beside an explicit JOIN folds into one join chain, and a
//! LATERAL after a join correlates through qualified outer keys.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::error::SqlError;
use crate::types::*;

const JOINED: &str = "FROM users u JOIN tags g ON g.user_id = u.id";

/// A TopK LATERAL correlated on `outer` after `JOINED`, in both spellings.
fn top_k_spellings(outer: &str) -> [String; 2] {
    let lateral = format!(
        "LATERAL (SELECT o.amount FROM orders o WHERE o.cust_id = {outer} \
         ORDER BY o.amount DESC LIMIT 2) x"
    );
    [
        format!("SELECT u.id, g.tag, x.amount {JOINED}, {lateral}"),
        format!("SELECT u.id, g.tag, x.amount {JOINED} JOIN {lateral} ON true"),
    ]
}

/// The LATERAL plan of `plan`, looked through any tail.
fn lateral_of(plan: &SqlPlan) -> &SqlPlan {
    match plan {
        SqlPlan::Subquery { input, .. } => lateral_of(input),
        other => other,
    }
}

#[test]
fn a_comma_lateral_after_a_join_plans_over_the_join_with_qualified_keys() {
    for (outer, key) in [("u.id", "u.id"), ("g.user_id", "g.user_id")] {
        for sql in top_k_spellings(outer) {
            let plan = plan_select_sql(&sql);
            let SqlPlan::LateralTopK(top_k) = lateral_of(&plan) else {
                panic!("{sql}: expected a LateralTopK, got {plan:?}");
            };
            assert!(
                matches!(top_k.outer.as_ref(), SqlPlan::Join { .. }),
                "{sql}: {plan:?}"
            );
            assert_eq!(
                top_k.correlation_keys,
                vec![(key.to_string(), "cust_id".to_string())],
                "{sql}"
            );
            // A merged outer row keys its fields by their own qualifiers.
            assert_eq!(top_k.outer_alias, None, "{sql}");
            assert!(!top_k.left_join, "{sql}");
        }
    }
}

#[test]
fn a_single_outer_relation_keeps_bare_keys() {
    let plan = plan_select_sql(
        "SELECT u.id, x.amount FROM users u, LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 2) x",
    );
    let SqlPlan::LateralTopK(top_k) = lateral_of(&plan) else {
        panic!("expected a LateralTopK, got {plan:?}");
    };
    assert_eq!(
        top_k.correlation_keys,
        vec![("id".to_string(), "cust_id".to_string())]
    );
    assert_eq!(top_k.outer_alias.as_deref(), Some("u"));
}

#[test]
fn a_hash_lateral_after_a_join_keys_its_left_side_by_qualifier() {
    let sql = format!(
        "SELECT u.id, x.amount {JOINED}, LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id = u.id) x"
    );
    let plan = plan_select_sql(&sql);
    let SqlPlan::Join { left, on, .. } = lateral_of(&plan) else {
        panic!("{sql}: expected a hash join, got {plan:?}");
    };
    assert!(matches!(left.as_ref(), SqlPlan::Join { .. }), "{plan:?}");
    assert_eq!(on, &vec![("u.id".to_string(), "cust_id".to_string())]);
}

#[test]
fn a_loop_lateral_after_a_join_takes_no_outer_alias() {
    let sql = format!(
        "SELECT u.id, x.amount {JOINED}, LATERAL (SELECT o.amount FROM orders o \
         WHERE o.cust_id > u.id ORDER BY o.amount DESC LIMIT 1) x"
    );
    let plan = plan_select_sql(&sql);
    let SqlPlan::LateralLoop(lateral) = lateral_of(&plan) else {
        panic!("{sql}: expected a LateralLoop, got {plan:?}");
    };
    assert!(
        matches!(lateral.outer.as_ref(), SqlPlan::Join { .. }),
        "{plan:?}"
    );
    assert_eq!(lateral.outer_alias, None);
}

#[test]
fn a_join_after_a_comma_lateral_joins_the_lateral_rows() {
    let sql = "SELECT u.id, x.amount, c.k FROM users u, LATERAL (SELECT o.amount FROM orders o \
               WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x \
               JOIN orders c ON c.amount > x.amount";
    let plan = plan_select_sql(sql);
    let rendered = format!("{plan:?}");
    assert!(
        rendered.contains("Join {") && rendered.contains("LateralTopK("),
        "{sql}: {plan:?}"
    );
}

#[test]
fn an_on_clause_that_reads_another_comma_item_is_refused() {
    let sql = "SELECT u.id FROM users u, LATERAL (SELECT o.amount FROM orders o \
               WHERE o.cust_id = u.id LIMIT 1) x JOIN tags g ON g.user_id = u.id";
    let error = match try_plan_select_sql(sql) {
        Ok(plan) => panic!("{sql}: expected a refusal, got {plan:?}"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, SqlError::InvalidFromReference { table } if table == "u"),
        "{sql}: {error:?}"
    );
    assert_eq!(
        error.to_string(),
        "invalid reference to FROM-clause entry for table \"u\"",
        "{sql}"
    );
}

#[test]
fn a_bare_on_column_of_another_comma_item_is_refused() {
    // `views` belongs to `a`, outside the item that holds the ON clause.
    // Neither `x` nor `y` resolves it.
    let sql = "SELECT a.id FROM articles a, LATERAL (SELECT o.amount FROM orders o \
               WHERE o.cust_id = a.id LIMIT 1) x JOIN LATERAL (SELECT o2.amount AS b \
               FROM orders o2 WHERE o2.cust_id = a.id LIMIT 1) y \
               ON y.b = x.amount AND views > 0";
    let error = match try_plan_select_sql(sql) {
        Ok(plan) => panic!("{sql}: expected a refusal, got {plan:?}"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, SqlError::UnknownColumn { column, .. } if column == "views"),
        "{sql}: {error:?}"
    );
}

#[test]
fn a_lateral_that_reads_a_later_comma_item_is_refused() {
    let sql = "SELECT u.id FROM users u, LATERAL (SELECT o.amount FROM orders o \
               WHERE o.cust_id = g.user_id LIMIT 1) x, tags g";
    let error = match try_plan_select_sql(sql) {
        Ok(plan) => panic!("{sql}: expected a refusal, got {plan:?}"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, SqlError::InvalidFromReference { table } if table == "g"),
        "{sql}: {error:?}"
    );
    assert_eq!(
        error.to_string(),
        "invalid reference to FROM-clause entry for table \"g\"",
        "{sql}"
    );
}

#[test]
fn a_right_join_inside_a_comma_item_plans_as_a_nested_join() {
    let sql = "SELECT u.id, w.id, g.tag FROM users u, LATERAL (SELECT o.amount FROM orders o \
               WHERE o.cust_id = u.id LIMIT 1) x, tags g RIGHT JOIN users w ON w.id = g.user_id";
    let plan = plan_select_sql(sql);
    let rendered = format!("{plan:?}");
    assert!(
        rendered.contains("join_type: Cross") && rendered.contains("join_type: Right"),
        "{sql}: {plan:?}"
    );
}

#[test]
fn a_correlated_lateral_inside_a_right_join_item_is_refused() {
    let outside = "SELECT u.id FROM users u, LATERAL (SELECT o.amount FROM orders o \
                   WHERE o.cust_id = u.id LIMIT 1) x RIGHT JOIN tags g ON true";
    assert!(
        matches!(
            try_plan_select_sql(outside),
            Err(SqlError::FeatureNotSupported { .. })
        ),
        "{outside}"
    );
    let inside = "SELECT u.id FROM users u, tags g RIGHT JOIN LATERAL (SELECT o.amount \
                  FROM orders o WHERE o.cust_id = g.user_id) x ON true";
    assert!(
        matches!(
            try_plan_select_sql(inside),
            Err(SqlError::InvalidColumnReference { .. })
        ),
        "{inside}"
    );
}
