// SPDX-License-Identifier: Apache-2.0

//! Names inside a LATERAL subquery resolve inner-first, as in PostgreSQL.
//!
//! A bare name binds to the inner relation when it resolves there, else to
//! the outer relation. A qualifier naming the inner relation reads it, even
//! when an outer relation has the same name. An inner alias hides the inner
//! collection name. Each outer column takes the marked outer qualifier, so
//! the join binds it to the outer row's value.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::types::plan::referenced_columns;
use crate::types::*;

/// The columns each sort key reads.
fn key_columns(keys: &[SortKey]) -> Vec<Vec<String>> {
    keys.iter()
        .map(|key| referenced_columns(&key.expr))
        .collect()
}

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// The name the plan gives outer column `relation.column`.
fn outer(qualified: &str) -> String {
    nodedb_query::working_field::lateral_outer_name(qualified)
}

fn top_k(sql: &str) -> LateralTopKPlan {
    let mut plan = plan_select_sql(sql);
    // A renamed or evaluated entry takes a tail over the lateral rows.
    if let SqlPlan::Subquery { input, .. } = plan {
        plan = *input;
    }
    match plan {
        SqlPlan::LateralTopK(top_k) => top_k,
        plan => panic!("{sql}: expected LateralTopK, got {plan:?}"),
    }
}

#[test]
fn a_bare_outer_column_in_the_inner_order_by_reads_the_outer_row() {
    let plan = top_k(
        "SELECT x.views FROM users u, LATERAL (SELECT a.views FROM articles a \
         WHERE a.id = u.id ORDER BY abs(views - target) LIMIT 1) x",
    );
    assert_eq!(
        key_columns(&plan.inner_order_by),
        vec![vec!["views".to_string(), outer("u.target")]]
    );
}

#[test]
fn a_bare_name_the_inner_relation_declares_stays_inner() {
    // The outer relation declares `views` too. The inner one wins.
    let plan = top_k(
        "SELECT x.views FROM articles o, LATERAL (SELECT a.views FROM articles a \
         WHERE a.id = o.id ORDER BY views DESC, title LIMIT 1) x",
    );
    assert_eq!(
        key_columns(&plan.inner_order_by),
        vec![columns(&["views"]), columns(&["title"])]
    );
}

#[test]
fn a_qualified_outer_column_of_a_same_named_inner_field_reads_the_outer_row() {
    let plan = top_k(
        "SELECT x.views FROM articles o, LATERAL (SELECT a.views FROM articles a \
         WHERE a.id = o.id ORDER BY abs(a.views - o.views) LIMIT 1) x",
    );
    assert_eq!(
        key_columns(&plan.inner_order_by),
        vec![vec!["views".to_string(), outer("o.views")]]
    );
}

#[test]
fn the_loop_inner_scan_qualifies_a_bare_outer_column() {
    let sql = "SELECT x.views FROM users u JOIN LATERAL (SELECT a.views FROM articles a \
               WHERE a.views > 0 ORDER BY abs(views - target) LIMIT 1) x ON true";
    let SqlPlan::LateralLoop(lateral_loop) = plan_select_sql(sql) else {
        panic!("{sql}: expected LateralLoop");
    };
    let SqlPlan::Scan { sort_keys, .. } = lateral_loop.inner.as_ref() else {
        panic!("{sql}: expected an inner Scan, got {lateral_loop:?}");
    };
    assert_eq!(
        key_columns(sort_keys),
        vec![vec!["views".to_string(), outer("u.target")]]
    );
}

#[test]
fn a_bare_outer_column_in_the_inner_where_correlates() {
    let plan = top_k(
        "SELECT x.views FROM users u, LATERAL (SELECT a.views FROM articles a \
         WHERE a.title = name ORDER BY a.views LIMIT 1) x",
    );
    assert_eq!(
        plan.correlation_keys,
        vec![("name".to_string(), "title".to_string())]
    );
}

#[test]
fn an_evaluated_entry_over_a_bare_outer_column_keeps_its_written_name() {
    let plan = top_k(
        "SELECT u.id FROM users u, LATERAL (SELECT views - target FROM articles a \
         WHERE a.id = u.id LIMIT 1) x",
    );
    let entry = plan.inner_projection.iter().find_map(|entry| match entry {
        Projection::Computed { expr, alias } if alias == "views - target" => Some(expr),
        _ => None,
    });
    let Some(expr) = entry else {
        panic!("expected the entry 'views - target', got {plan:?}");
    };
    assert_eq!(
        referenced_columns(expr),
        vec!["views".to_string(), outer("u.target")]
    );
}

#[test]
fn an_order_by_key_naming_a_renamed_inner_column_sorts_by_that_column() {
    let plan = top_k(
        "SELECT x.target FROM users u, LATERAL (SELECT a.views AS target FROM articles a \
         WHERE a.id = u.id ORDER BY target DESC LIMIT 1) x",
    );
    assert_eq!(key_columns(&plan.inner_order_by), vec![columns(&["views"])]);
}

/// `FROM t, LATERAL (SELECT * FROM t WHERE t.k = 1) s` reads the inner `t`,
/// as in PostgreSQL. It reads no outer row, so it is a plain join side.
#[test]
fn a_qualifier_shared_with_an_outer_relation_reads_the_inner_relation() {
    for sql in [
        "SELECT s.views FROM articles, LATERAL (SELECT * FROM articles \
         WHERE articles.views = 1) s",
        "SELECT s.views FROM articles, LATERAL (SELECT * FROM articles \
         WHERE articles.views = 1 ORDER BY articles.title LIMIT 1) s",
    ] {
        let plan = plan_select_sql(sql);
        let SqlPlan::Join { right, .. } = &plan else {
            panic!("{sql}: expected a plain join, got {plan:?}");
        };
        assert!(!format!("{right:?}").contains("lateral_outer"), "{sql}");
    }
}

/// A LATERAL subquery that reads no outer row keeps each of its clauses, a
/// second relation included.
#[test]
fn an_independent_lateral_plans_as_a_derived_table() {
    for (body, kept) in [
        (
            "SELECT * FROM articles a JOIN orders o ON o.id = a.id",
            "right: Scan { collection: \"orders\"",
        ),
        (
            "SELECT a.title, count(*) AS c FROM articles a GROUP BY a.title",
            "Aggregate {",
        ),
        ("SELECT DISTINCT a.title FROM articles a", "distinct: true"),
    ] {
        let sql = format!("SELECT s.* FROM users u, LATERAL ({body}) s");
        let plan = format!("{:?}", plan_select_sql(&sql));
        assert!(plan.contains(kept), "{sql}: {plan}");
        assert!(!plan.contains("LateralLoop"), "{sql}: {plan}");
    }
}

/// The plan of a correlated subquery scans one inner relation, so a second
/// one is refused and never dropped.
#[test]
fn a_correlated_lateral_refuses_a_second_inner_relation() {
    for body in [
        "SELECT a.* FROM articles a JOIN orders o ON o.id = a.id WHERE a.id = u.id",
        "SELECT * FROM articles a, orders o WHERE a.id = u.id",
    ] {
        let sql = format!("SELECT s.* FROM users u, LATERAL ({body}) s");
        let error = try_plan_select_sql(&sql).expect_err(&sql).to_string();
        assert!(error.contains("one relation of its own"), "{sql}: {error}");
    }
}

/// A bare name the shadowed outer relation alone resolves still reads it.
#[test]
fn a_bare_name_reads_an_outer_relation_the_inner_one_shadows() {
    let sql = "SELECT x.views FROM users a, LATERAL (SELECT a.views FROM articles a \
               WHERE a.views > 0 ORDER BY abs(a.views - target) LIMIT 1) x";
    let SqlPlan::LateralLoop(lateral_loop) = plan_select_sql(sql) else {
        panic!("{sql}: expected LateralLoop");
    };
    let SqlPlan::Scan { sort_keys, .. } = lateral_loop.inner.as_ref() else {
        panic!("{sql}: expected an inner Scan, got {lateral_loop:?}");
    };
    assert_eq!(
        key_columns(sort_keys),
        vec![vec!["views".to_string(), outer("a.target")]]
    );
}

#[test]
fn an_inner_alias_hides_the_inner_collection_name() {
    // The inner relation goes by `a`, so `articles.views` is the outer column.
    let plan = top_k(
        "SELECT x.views FROM articles, LATERAL (SELECT a.views FROM articles a \
         WHERE a.id = articles.id ORDER BY abs(a.views - articles.views) LIMIT 1) x",
    );
    assert_eq!(
        key_columns(&plan.inner_order_by),
        vec![vec!["views".to_string(), outer("articles.views")]]
    );
    assert_eq!(
        plan.correlation_keys,
        vec![("id".to_string(), "id".to_string())]
    );
}
