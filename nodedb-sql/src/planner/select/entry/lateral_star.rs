// SPDX-License-Identifier: Apache-2.0

//! A star over a LATERAL join lists the inner SELECT list and no other
//! stored inner field.

use super::fixtures::plan_select_sql;
use crate::types::*;

const LOOP: &str = "LATERAL (SELECT o.amount AS a, o.id FROM orders o WHERE o.amount > u.floor) x";
const TOP_K: &str = "LATERAL (SELECT o.amount AS a, o.id FROM orders o WHERE o.user_id = u.id \
                     ORDER BY o.amount LIMIT 1) x";
const HASH: &str = "LATERAL (SELECT o.amount AS a, o.id FROM orders o WHERE o.user_id = u.id) x";

/// The SELECT list of the tail `plan` ends in, one name per entry.
fn tail_list(plan: &SqlPlan) -> Vec<String> {
    let SqlPlan::Subquery { projection, .. } = plan else {
        panic!("expected a tail, got {plan:?}");
    };
    projection
        .iter()
        .map(|entry| match entry {
            Projection::Column(name) => name.clone(),
            Projection::Star => "*".to_string(),
            Projection::QualifiedStar(qualifier) => format!("{qualifier}.*"),
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
                alias.clone()
            }
        })
        .collect()
}

/// `users` accepts undeclared columns, so its star reads the rows. Without
/// the tail the plan keeps `*` and the rows show every stored `orders`
/// field. The mutation that turns this red: `read_from_rows` returns false.
#[test]
fn a_star_over_an_open_outer_side_lists_the_inner_columns() {
    for lateral in [LOOP, TOP_K, HASH] {
        for (list, expected) in [
            ("*", vec!["u.*", "x.a", "x.id"]),
            ("x.*", vec!["x.a", "x.id"]),
            ("x.*, u.id", vec!["x.a", "x.id", "u.id"]),
            ("DISTINCT *", vec!["u.*", "x.a", "x.id"]),
            ("DISTINCT ON (u.id) *", vec!["u.*", "x.a", "x.id"]),
        ] {
            let sql = format!("SELECT {list} FROM users u, {lateral}");
            assert_eq!(tail_list(&plan_select_sql(&sql)), expected, "{sql}");
        }
    }
}

/// An inner `SELECT *` exposes every stored field, so the star stays.
#[test]
fn an_inner_star_keeps_the_outer_star() {
    let plan = plan_select_sql(
        "SELECT * FROM users u, LATERAL (SELECT * FROM orders o WHERE o.amount > u.floor) x",
    );
    let SqlPlan::LateralLoop(lateral) = &plan else {
        panic!("expected LateralLoop, got {plan:?}");
    };
    assert!(
        matches!(lateral.projection.as_slice(), [Projection::Star]),
        "{plan:?}"
    );
}

/// A later join, a later LATERAL and a WHERE subquery read the lateral rows
/// too. Without the list each star shows every stored `orders` field.
#[test]
fn a_star_over_a_larger_from_lists_the_inner_columns() {
    let joined = format!("SELECT * FROM users u JOIN {LOOP} ON true JOIN docs d ON d.id = u.id");
    assert_eq!(
        tail_list(&plan_select_sql(&joined)),
        ["u.*", "x.a", "x.id", "d.*"],
        "{joined}"
    );
    let filtered = format!("SELECT * FROM users u, {LOOP} WHERE u.id IN (SELECT d.id FROM docs d)");
    assert_eq!(
        tail_list(&plan_select_sql(&filtered)),
        ["u.*", "x.a", "x.id"],
        "{filtered}"
    );
    let two = format!(
        "SELECT * FROM users u JOIN {LOOP} ON true \
         JOIN LATERAL (SELECT d.kind FROM docs d WHERE d.rank > u.floor) y ON true"
    );
    assert_eq!(
        tail_list(&plan_select_sql(&two)),
        ["u.*", "x.a", "x.id", "y.kind"],
        "{two}"
    );
}
