// SPDX-License-Identifier: Apache-2.0

//! The outer key of a WHERE or SELECT-list subquery over joined FROM rows.
//!
//! A join's merged row keys each field `qualifier.column`, and two relations
//! can share a column name. The key names the relation the query names.

use super::fixtures::plan_select_sql;
use crate::types::*;

const JOINED: &str = "FROM users u JOIN orders o ON u.id = o.user_id";

/// The subquery join of `join_type` on the left spine of `plan`.
fn subquery_keys(plan: &SqlPlan, join_type: JoinType) -> Vec<String> {
    match plan {
        SqlPlan::Subquery { input, .. } | SqlPlan::Aggregate { input, .. } => {
            subquery_keys(input, join_type)
        }
        SqlPlan::Join {
            join_type: found,
            on,
            ..
        } if *found == join_type => on.iter().map(|(outer, _)| outer.clone()).collect(),
        SqlPlan::Join { left, .. } => subquery_keys(left, join_type),
        other => panic!("no {join_type:?} join in {other:?}"),
    }
}

/// Each subquery form keys on the second relation's `id`. A bare `id` key
/// reads the first relation's.
#[test]
fn a_subquery_over_a_join_keys_on_the_relation_it_names() {
    for (predicate, join_type, keys) in [
        (
            "o.id IN (SELECT id FROM docs)",
            JoinType::Semi,
            vec!["o.id"],
        ),
        (
            "o.id = ANY (SELECT id FROM docs)",
            JoinType::Semi,
            vec!["o.id"],
        ),
        (
            "o.id NOT IN (SELECT id FROM docs)",
            JoinType::AntiNullAware,
            vec!["o.id"],
        ),
        (
            "EXISTS (SELECT 1 FROM docs d WHERE d.id = o.id)",
            JoinType::Semi,
            vec!["o.id"],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM docs d WHERE o.id = d.id)",
            JoinType::Anti,
            vec!["o.id"],
        ),
        (
            "o.id IN (SELECT d.id FROM docs d WHERE d.kind = o.kind)",
            JoinType::Semi,
            vec!["o.kind", "o.id"],
        ),
        (
            "o.id = (SELECT max(d.id) FROM docs d WHERE d.kind = o.kind)",
            JoinType::ScalarLeft,
            vec!["o.kind"],
        ),
        (
            "u.id IN (SELECT id FROM docs)",
            JoinType::Semi,
            vec!["u.id"],
        ),
    ] {
        let sql = format!("SELECT u.id, o.id {JOINED} WHERE {predicate}");
        let plan = plan_select_sql(&sql);
        assert_eq!(subquery_keys(&plan, join_type), keys, "{sql}");
    }
}

/// A SELECT-list subquery keys on the relation it names.
#[test]
fn a_select_list_subquery_over_a_join_keys_on_the_relation_it_names() {
    let sql =
        format!("SELECT u.id, (SELECT max(d.size) FROM docs d WHERE d.id = o.id) AS size {JOINED}");
    let plan = plan_select_sql(&sql);
    assert_eq!(
        subquery_keys(&plan, JoinType::ScalarLeft),
        ["o.id"],
        "{sql}"
    );
}

/// A single relation's rows carry bare names, so the key stays bare for a
/// qualified reference.
#[test]
fn a_subquery_over_one_relation_keys_on_the_bare_column() {
    for predicate in [
        "o.id IN (SELECT id FROM docs)",
        "EXISTS (SELECT 1 FROM docs d WHERE d.id = o.id)",
    ] {
        let sql = format!("SELECT o.id FROM orders o WHERE {predicate}");
        let plan = plan_select_sql(&sql);
        assert_eq!(subquery_keys(&plan, JoinType::Semi), ["id"], "{sql}");
    }
}
