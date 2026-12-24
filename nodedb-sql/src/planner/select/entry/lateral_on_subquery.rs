// SPDX-License-Identifier: Apache-2.0

//! A subquery in the ON clause of a JOIN LATERAL.
//!
//! An INNER LATERAL joins each ON subquery over its rows. A LEFT LATERAL
//! tests each one per merged row, so the lateral plan carries it.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::error::SqlError;
use crate::types::*;

const TOP_2: &str = "LATERAL (SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";
const EVERY: &str = "LATERAL (SELECT o.amount FROM orders o WHERE o.cust_id = u.id) x";
const IN_BIG: &str = "x.amount IN (SELECT o.amount FROM orders o WHERE o.amount > 15)";

/// `plan` with every tail looked through.
fn under_tails(plan: &SqlPlan) -> &SqlPlan {
    match plan {
        SqlPlan::Subquery { input, .. } => under_tails(input),
        other => other,
    }
}

/// The join of `join_type` in `plan`, looked through tails, and its left
/// side.
fn join_of(plan: &SqlPlan, join_type: JoinType) -> (&SqlPlan, &[(String, String)], &[Filter]) {
    match under_tails(plan) {
        SqlPlan::Join {
            left,
            on,
            join_type: found,
            filters,
            ..
        } if *found == join_type => (left.as_ref(), on.as_slice(), filters.as_slice()),
        other => panic!("expected a {join_type:?} join, got {other:?}"),
    }
}

/// The ON subqueries of the LEFT lateral plan of `sql`.
fn left_tests(sql: &str) -> Vec<LateralOnSubquery> {
    let plan = plan_select_sql(sql);
    match under_tails(&plan) {
        SqlPlan::LateralTopK(top_k) => {
            assert!(top_k.left_join, "{sql}");
            top_k.on_subqueries.clone()
        }
        SqlPlan::LateralLoop(lateral_loop) => {
            assert!(lateral_loop.left_join, "{sql}");
            lateral_loop.on_subqueries.clone()
        }
        other => panic!("{sql}: expected a LATERAL plan, got {other:?}"),
    }
}

#[test]
fn an_inner_on_in_subquery_plans_as_a_semi_join_over_the_lateral_rows() {
    for join in ["JOIN", "INNER JOIN"] {
        let sql = format!("SELECT u.id, x.amount FROM users u {join} {TOP_2} ON {IN_BIG}");
        let plan = plan_select_sql(&sql);
        let (left, on, _) = join_of(&plan, JoinType::Semi);
        let SqlPlan::LateralTopK(top_k) = under_tails(left) else {
            panic!("{sql}: expected the semi join over a LateralTopK, got {plan:?}");
        };
        assert!(top_k.on_subqueries.is_empty(), "{sql}");
        assert!(!top_k.left_join, "{sql}");
        assert_eq!(
            on,
            [("x.amount".to_string(), "amount".to_string())],
            "{sql}"
        );
    }
}

#[test]
fn an_inner_on_keeps_its_plain_conjuncts_on_the_lateral_plan() {
    let sql = format!("SELECT u.id FROM users u JOIN {TOP_2} ON x.amount > 1 AND {IN_BIG}");
    let plan = plan_select_sql(&sql);
    let (left, _, _) = join_of(&plan, JoinType::Semi);
    let SqlPlan::LateralTopK(top_k) = under_tails(left) else {
        panic!("expected a LateralTopK, got {plan:?}");
    };
    assert_eq!(top_k.join_filters.len(), 1, "{plan:?}");
}

#[test]
fn an_inner_on_exists_and_not_in_plan_as_semi_and_anti_joins() {
    let exists = format!(
        "SELECT u.id FROM users u JOIN {TOP_2} \
         ON EXISTS (SELECT 1 FROM tags g WHERE g.user_id = u.id)"
    );
    let plan = plan_select_sql(&exists);
    let (_, on, _) = join_of(&plan, JoinType::Semi);
    assert_eq!(on, [("u.id".to_string(), "user_id".to_string())]);

    let not_in = format!(
        "SELECT u.id FROM users u JOIN {TOP_2} \
         ON x.amount NOT IN (SELECT o.amount FROM orders o)"
    );
    join_of(&plan_select_sql(&not_in), JoinType::AntiNullAware);
}

#[test]
fn an_inner_on_scalar_subquery_joins_with_its_comparison() {
    let sql = format!(
        "SELECT u.id FROM users u JOIN {TOP_2} \
         ON x.amount < (SELECT max(o.amount) FROM orders o)"
    );
    let plan = plan_select_sql(&sql);
    let (left, on, filters) = join_of(&plan, JoinType::ScalarCross);
    assert!(on.is_empty());
    assert_eq!(filters.len(), 1, "{plan:?}");
    assert!(matches!(under_tails(left), SqlPlan::LateralTopK(_)));
}

#[test]
fn a_cross_join_lateral_with_no_on_keeps_its_plan() {
    let plan = plan_select_sql(&format!("SELECT u.id FROM users u CROSS JOIN {TOP_2}"));
    assert!(
        matches!(under_tails(&plan), SqlPlan::LateralTopK(top_k) if top_k.on_subqueries.is_empty()),
        "{plan:?}"
    );
}

#[test]
fn a_left_on_in_subquery_fills_on_subqueries() {
    let sql = format!("SELECT u.id, x.amount FROM users u LEFT JOIN {TOP_2} ON {IN_BIG}");
    let tests = left_tests(&sql);
    let [test] = tests.as_slice() else {
        panic!("{sql}: expected one ON subquery, got {tests:?}");
    };
    assert_eq!(test.kind, LateralOnKind::Semi);
    assert_eq!(
        test.keys,
        vec![("x.amount".to_string(), "amount".to_string())]
    );
    assert!(test.filters.is_empty());
}

#[test]
fn a_left_on_test_takes_each_subquery_kind() {
    let cases = [
        (
            "x.amount NOT IN (SELECT o.amount FROM orders o)".to_string(),
            LateralOnKind::AntiNullAware,
        ),
        (
            "EXISTS (SELECT 1 FROM tags g WHERE g.user_id = u.id)".to_string(),
            LateralOnKind::Semi,
        ),
        (
            "NOT EXISTS (SELECT 1 FROM tags g WHERE g.user_id = u.id)".to_string(),
            LateralOnKind::Anti,
        ),
    ];
    for (predicate, kind) in cases {
        let sql = format!("SELECT u.id FROM users u LEFT JOIN {TOP_2} ON {predicate}");
        let tests = left_tests(&sql);
        assert_eq!(tests.len(), 1, "{sql}");
        assert_eq!(tests[0].kind, kind, "{sql}");
    }

    // A correlated EXISTS keys the merged row by the outer column.
    let exists = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON EXISTS (SELECT 1 FROM tags g WHERE g.user_id = u.id)"
    );
    assert_eq!(
        left_tests(&exists)[0].keys,
        vec![("u.id".to_string(), "user_id".to_string())]
    );
}

#[test]
fn a_left_on_scalar_subquery_carries_its_comparison() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON x.amount < (SELECT max(o.amount) FROM orders o)"
    );
    let tests = left_tests(&sql);
    let [test] = tests.as_slice() else {
        panic!("{sql}: expected one ON subquery, got {tests:?}");
    };
    let LateralOnKind::Scalar {
        value_field,
        row_field,
    } = &test.kind
    else {
        panic!("{sql}: expected a scalar test, got {test:?}");
    };
    assert!(
        row_field.ends_with(&format!(".{value_field}")),
        "{row_field}"
    );
    assert_eq!(test.filters.len(), 1, "{test:?}");
    // The test runs the scalar body itself, never its join side.
    assert!(!matches!(test.plan, SqlPlan::Cte(_)), "{test:?}");
}

#[test]
fn a_left_on_subquery_never_takes_the_hash_join() {
    let sql = format!("SELECT u.id, x.amount FROM users u LEFT JOIN {EVERY} ON {IN_BIG}");
    let plan = plan_select_sql(&sql);
    let SqlPlan::LateralLoop(lateral_loop) = under_tails(&plan) else {
        panic!("{sql}: expected a LateralLoop, got {plan:?}");
    };
    assert_eq!(lateral_loop.on_subqueries.len(), 1);
    assert_eq!(
        lateral_loop.correlation_predicates,
        vec![("cust_id".to_string(), "id".to_string())]
    );

    // Without an ON subquery the same LATERAL stays a hash join.
    let plain = format!("SELECT u.id, x.amount FROM users u LEFT JOIN {EVERY} ON x.amount > 1");
    assert!(
        matches!(under_tails(&plan_select_sql(&plain)), SqlPlan::Join { .. }),
        "{plain}"
    );
}

#[test]
fn a_left_on_keeps_plain_conjuncts_as_join_filters() {
    let sql = format!("SELECT u.id FROM users u LEFT JOIN {TOP_2} ON x.amount > 1 AND {IN_BIG}");
    let plan = plan_select_sql(&sql);
    let SqlPlan::LateralTopK(top_k) = under_tails(&plan) else {
        panic!("{sql}: expected a LateralTopK, got {plan:?}");
    };
    assert_eq!(top_k.join_filters.len(), 1);
    assert_eq!(top_k.on_subqueries.len(), 1);
}

#[test]
fn a_left_on_exists_with_a_correlated_inequality_is_refused() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON EXISTS (SELECT 1 FROM tags g WHERE g.user_id > u.id)"
    );
    let error = try_plan_select_sql(&sql).expect_err("a correlated inequality is refused");
    assert!(
        matches!(&error, SqlError::FeatureNotSupported { detail } if detail.contains("inequality")),
        "{error:?}"
    );
}

/// The correlation key of the first correlation column.
fn corr_0() -> String {
    crate::planner::subquery::correlated_side::corr_key(0)
}

#[test]
fn a_left_on_correlated_scalar_keys_its_value_by_the_correlation_columns() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON x.amount < (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id)"
    );
    let tests = left_tests(&sql);
    let [test] = tests.as_slice() else {
        panic!("{sql}: expected one ON subquery, got {tests:?}");
    };
    let LateralOnKind::ScalarKeyed {
        value_field,
        row_field,
        present_field,
        present_row_field,
    } = &test.kind
    else {
        panic!("{sql}: expected a keyed scalar test, got {test:?}");
    };
    assert!(
        row_field.ends_with(&format!(".{value_field}")),
        "{row_field}"
    );
    assert!(
        present_row_field.ends_with(&format!(".{present_field}")),
        "{present_row_field}"
    );
    assert_ne!(value_field, present_field);
    assert_eq!(test.keys, vec![("u.id".to_string(), corr_0())]);
    assert_eq!(test.filters.len(), 1, "{test:?}");
    // The test runs the decorrelated body, never its join side.
    assert!(!matches!(test.plan, SqlPlan::Cte(_)), "{test:?}");
}

#[test]
fn a_left_on_correlated_count_reads_its_empty_group_value() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON x.amount > (SELECT count(*) FROM orders o WHERE o.cust_id = u.id)"
    );
    let tests = left_tests(&sql);
    let [test] = tests.as_slice() else {
        panic!("{sql}: expected one ON subquery, got {tests:?}");
    };
    let LateralOnKind::ScalarKeyed { present_field, .. } = &test.kind else {
        panic!("{sql}: expected a keyed scalar test, got {test:?}");
    };
    // The comparison reads 0 through a CASE over the presence marker.
    assert_eq!(test.filters.len(), 1, "{test:?}");
    let marker = format!("{present_field:?}");
    assert!(
        format!("{:?}", test.filters).contains(marker.trim_matches('"')),
        "{test:?}"
    );
}

#[test]
fn a_left_on_correlated_not_in_keys_its_value_last() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON x.amount NOT IN (SELECT o.amount FROM orders o WHERE o.cust_id = u.id)"
    );
    let tests = left_tests(&sql);
    let [test] = tests.as_slice() else {
        panic!("{sql}: expected one ON subquery, got {tests:?}");
    };
    assert_eq!(test.kind, LateralOnKind::AntiNullAwareCorrelated);
    assert_eq!(
        test.keys,
        vec![
            ("u.id".to_string(), corr_0()),
            (
                "x.amount".to_string(),
                crate::planner::subquery::in_correlated::in_value_key()
            ),
        ]
    );
    assert!(test.filters.is_empty());
    assert!(!matches!(test.plan, SqlPlan::Cte(_)), "{test:?}");
}

#[test]
fn a_left_on_correlated_in_is_a_semi_test_on_both_keys() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON x.amount IN (SELECT o.amount FROM orders o WHERE o.cust_id = u.id)"
    );
    let tests = left_tests(&sql);
    let [test] = tests.as_slice() else {
        panic!("{sql}: expected one ON subquery, got {tests:?}");
    };
    assert_eq!(test.kind, LateralOnKind::Semi);
    assert_eq!(test.keys.len(), 2, "{test:?}");
    assert_eq!(test.keys[0], ("u.id".to_string(), corr_0()));
    assert!(!matches!(test.plan, SqlPlan::Cte(_)), "{test:?}");
}

#[test]
fn a_left_on_mixes_a_correlated_and_an_uncorrelated_scalar() {
    let sql = format!(
        "SELECT u.id FROM users u LEFT JOIN {TOP_2} \
         ON x.amount < (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) \
         AND x.amount > (SELECT min(o.amount) FROM orders o)"
    );
    let tests = left_tests(&sql);
    assert_eq!(tests.len(), 2, "{tests:?}");
    let kinds: Vec<bool> = tests
        .iter()
        .map(|test| matches!(test.kind, LateralOnKind::ScalarKeyed { .. }))
        .collect();
    assert!(kinds.contains(&true) && kinds.contains(&false), "{tests:?}");
    // The last scalar test holds both comparisons, and no other test holds
    // a filter.
    let (last, rest) = tests.split_last().expect("two tests");
    assert!(rest.iter().all(|test| test.filters.is_empty()), "{tests:?}");
    let text = format!("{:?}", last.filters);
    assert!(
        text.contains("op: Lt") && text.contains("op: Gt"),
        "{tests:?}"
    );
}
