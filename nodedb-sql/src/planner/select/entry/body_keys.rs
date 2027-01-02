// SPDX-License-Identifier: Apache-2.0

//! The keys the rows of a named relation's body hold.
//!
//! The outer query reads a body by its output names, so the last SELECT list
//! of the body writes exactly those, in order.

use super::fixtures::plan_select_sql;
use crate::planner::select::body_projection_mut;
use crate::resolver::row_keys::row_keys;
use crate::types::*;

const JOINED: &str = "users u JOIN orders o ON u.id = o.user_id";

/// The keys the last SELECT list of `body` writes, read from the list itself.
fn written_keys(body: &SqlPlan) -> Vec<String> {
    match body {
        SqlPlan::Cte(CtePlan { outer, .. }) => return written_keys(outer),
        SqlPlan::Subquery {
            input, projection, ..
        } if projection.is_empty() => return written_keys(input),
        _ => {}
    }
    body_projection_mut(&mut body.clone())
        .unwrap_or_else(|| panic!("no SELECT list in {body:?}"))
        .iter()
        .map(|item| match item {
            Projection::Column(key) => key.clone(),
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
                alias.clone()
            }
            Projection::Star | Projection::QualifiedStar(_) => panic!("a star in {item:?}"),
        })
        .collect()
}

fn defined_body(body: &str) -> SqlPlan {
    let SqlPlan::Cte(CtePlan { definitions, .. }) =
        plan_select_sql(&format!("WITH q AS ({body}) SELECT * FROM q"))
    else {
        panic!("expected a CTE plan for {body}");
    };
    definitions.into_iter().next().expect("one definition").1
}

fn derived_body(body: &str) -> SqlPlan {
    let sql = format!("SELECT q.*, d.id AS z FROM ({body}) q CROSS JOIN docs d");
    fn left_of_join(plan: SqlPlan) -> SqlPlan {
        match plan {
            SqlPlan::Join { left, .. } => *left,
            SqlPlan::Subquery { input, .. } => left_of_join(*input),
            other => panic!("expected a join, got {other:?}"),
        }
    }
    match left_of_join(plan_select_sql(&sql)) {
        SqlPlan::Cte(CtePlan { definitions, .. }) => {
            definitions.into_iter().next().expect("one definition").1
        }
        side => side,
    }
}

#[test]
fn a_body_over_a_join_writes_its_output_names() {
    let semi = "WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)";
    for (body, names) in [
        (
            format!("SELECT u.id, o.total FROM {JOINED}"),
            vec!["id", "total"],
        ),
        (
            format!("SELECT u.id, o.id, o.total + 1 AS m FROM {JOINED}"),
            vec!["id", "id", "m"],
        ),
        (
            format!("SELECT u.id, o.total FROM {JOINED} ORDER BY o.total LIMIT 2"),
            vec!["id", "total"],
        ),
        (
            format!("SELECT DISTINCT u.id, o.total FROM {JOINED}"),
            vec!["id", "total"],
        ),
        (
            format!("SELECT u.id, u.name FROM users u {semi}"),
            vec!["id", "name"],
        ),
        (
            format!("SELECT u.id, upper(u.name) AS m FROM (SELECT * FROM users) u {semi}"),
            vec!["id", "m"],
        ),
        (
            "WITH a AS (SELECT id, name FROM users), b AS (SELECT user_id, total FROM orders) \
             SELECT a.id, b.total FROM a JOIN b ON a.id = b.user_id"
                .to_string(),
            vec!["id", "total"],
        ),
        (
            "SELECT u.id, l.total FROM users u, \
             LATERAL (SELECT o.total FROM orders o WHERE o.user_id = u.id) l"
                .to_string(),
            vec!["id", "total"],
        ),
    ] {
        let expected = row_keys(names.iter().copied());
        assert_eq!(written_keys(&defined_body(&body)), expected, "CTE: {body}");
        assert_eq!(
            written_keys(&derived_body(&body)),
            expected,
            "derived: {body}"
        );
    }
}

/// Every tail over a named join body states that the name ends the qualifiers
/// of the join, at each level.
#[test]
fn a_tail_over_a_named_join_marks_its_input() {
    use crate::planner::cte::inline_cte;
    use crate::planner::select::named_rows_body;

    fn inlined(plan: SqlPlan) -> SqlPlan {
        match plan {
            SqlPlan::Cte(CtePlan { definitions, outer }) => inlined(
                definitions
                    .iter()
                    .rev()
                    .fold(*outer, |plan, (name, body)| inline_cte(&plan, name, body)),
            ),
            other => other,
        }
    }
    /// Whether a tail of `plan` reads the join with no such statement.
    fn reads_join_unmarked(plan: &SqlPlan) -> bool {
        let SqlPlan::Subquery { input, .. } = plan else {
            return false;
        };
        match named_rows_body(input) {
            Some(body) => reads_join_unmarked(&inlined(body.clone())),
            None => matches!(**input, SqlPlan::Join { .. }) || reads_join_unmarked(input),
        }
    }
    let join = "SELECT * FROM users u JOIN timed_embeddings e ON u.id = e.pk_at";
    for sql in [
        format!("SELECT q.*, 1 AS z FROM ({join}) q"),
        format!("SELECT q.pk_at FROM ({join}) q WHERE q.pk_at IS NOT NULL"),
        format!("SELECT p.pk_at FROM (SELECT q.*, 1 AS z FROM ({join}) q) p"),
        format!("SELECT p.pk_at, 2 AS y FROM (SELECT q.*, 1 AS z FROM ({join}) q) p"),
        format!("WITH q AS ({join}), p AS (SELECT q.*, 1 AS z FROM q) SELECT p.pk_at FROM p"),
    ] {
        let plan = inlined(plan_select_sql(&sql));
        assert!(!reads_join_unmarked(&plan), "{sql}: {plan:?}");
    }
}
