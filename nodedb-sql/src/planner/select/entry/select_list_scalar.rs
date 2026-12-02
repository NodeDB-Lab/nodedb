// SPDX-License-Identifier: Apache-2.0

//! Scalar subqueries in the SELECT list.
//!
//! Each plans the scalar join a WHERE scalar plans, above the rows WHERE
//! keeps, or above the groups of a grouped query. The SELECT list reads its
//! value under its working qualifier.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::error::SqlError;
use crate::types::*;

const CORR_0: &str = "\0\0corr_0";
const SCALAR_VALUE: &str = "\0\0scalar_value";

/// The join `plan` is, with its type, keys, left side and SELECT list.
fn join_parts(plan: &SqlPlan) -> (JoinType, &[(String, String)], &SqlPlan, &[Projection]) {
    match plan {
        SqlPlan::Join {
            join_type,
            on,
            left,
            projection,
            ..
        } => (
            *join_type,
            on.as_slice(),
            left.as_ref(),
            projection.as_slice(),
        ),
        other => panic!("expected a join, got {other:?}"),
    }
}

/// The input, SELECT list and sort keys of the tail `plan` is.
fn tail_parts(plan: &SqlPlan) -> (&SqlPlan, &[Projection], &[SortKey]) {
    match plan {
        SqlPlan::Subquery {
            input,
            projection,
            sort_keys,
            ..
        } => (input.as_ref(), projection.as_slice(), sort_keys.as_slice()),
        other => panic!("expected a tail, got {other:?}"),
    }
}

/// The working qualifier of a scalar join's right side.
fn side_qualifier(plan: &SqlPlan) -> String {
    match plan {
        SqlPlan::Join { right, .. } => match right.as_ref() {
            SqlPlan::Cte(CtePlan { definitions, .. }) => definitions[0].0.clone(),
            other => panic!("expected a scalar side, got {other:?}"),
        },
        other => panic!("expected a join, got {other:?}"),
    }
}

/// Whether `expr` reads the scalar value under the working qualifier.
fn reads_scalar_value(expr: &SqlExpr) -> bool {
    matches!(
        expr,
        SqlExpr::Column { table: Some(table), name }
            if table.starts_with("\0\0scalar_") && name == SCALAR_VALUE
    )
}

/// An uncorrelated scalar joins as a scalar cross join above the outer
/// scan. The SELECT list reads its value under its alias.
#[test]
fn an_uncorrelated_scalar_plans_a_scalar_cross_join() {
    let plan = plan_select_sql("SELECT (SELECT count(*) FROM orders) AS n FROM users");
    let (join_type, on, left, projection) = join_parts(&plan);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert!(on.is_empty());
    assert!(matches!(left, SqlPlan::Scan { .. }), "{left:?}");
    assert!(
        matches!(
            projection,
            [Projection::Computed { expr, alias }] if alias == "n" && reads_scalar_value(expr)
        ),
        "{projection:?}"
    );
}

/// A correlated scalar is a scalar left join keyed on the outer column. An
/// outer row with no group reads NULL, so `max` reads the value as is.
#[test]
fn a_correlated_scalar_plans_a_scalar_left_join() {
    let plan = plan_select_sql(
        "SELECT u.id, (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) AS m \
         FROM users u",
    );
    let (join_type, on, _, projection) = join_parts(&plan);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(on, [("id".to_string(), CORR_0.to_string())]);
    assert!(matches!(&projection[0], Projection::Column(name) if name == "id"));
    assert!(
        matches!(&projection[1], Projection::Computed { expr, alias } if alias == "m" && reads_scalar_value(expr)),
        "{projection:?}"
    );
}

/// A count over no rows is 0. The item reads the presence marker, and the
/// expression evaluates in a tail over the joined rows.
#[test]
fn a_count_scalar_reads_zero_for_an_absent_group() {
    let plan = plan_select_sql(
        "SELECT u.id, (SELECT count(*) FROM tags t WHERE t.user_id = u.id) AS n FROM users u",
    );
    let (input, projection, _) = tail_parts(&plan);
    let (join_type, on, _, _) = join_parts(input);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(on, [("id".to_string(), CORR_0.to_string())]);
    let rendered = format!("{projection:?}");
    assert!(rendered.contains("scalar_present"), "{rendered}");
    assert!(rendered.contains("Case"), "{rendered}");
}

/// A scalar inside a wider expression evaluates in the tail, and ORDER BY
/// its alias sorts by that expression.
#[test]
fn a_scalar_inside_an_expression_sorts_by_its_alias() {
    let plan = plan_select_sql(
        "SELECT u.id, 1 + (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) AS x \
         FROM users u ORDER BY x",
    );
    let (input, _, sort_keys) = tail_parts(&plan);
    assert_eq!(join_parts(input).0, JoinType::ScalarLeft);
    let [key] = sort_keys else {
        panic!("expected one sort key, got {sort_keys:?}");
    };
    let rendered = format!("{:?}", key.expr);
    assert!(rendered.contains("BinaryOp"), "{rendered}");
    assert!(rendered.contains("scalar_value"), "{rendered}");
}

/// A positional key and a qualified outer column both sort the projected
/// rows by the names they carry.
#[test]
fn order_by_reads_the_projected_names() {
    let plan = plan_select_sql(
        "SELECT u.id, (SELECT count(*) FROM orders) AS n FROM users u ORDER BY 2, u.id",
    );
    let (input, _, sort_keys) = tail_parts(&plan);
    assert_eq!(join_parts(input).0, JoinType::ScalarCross);
    let names: Vec<&str> = sort_keys
        .iter()
        .map(|key| match &key.expr {
            SqlExpr::Column { table: None, name } => name.as_str(),
            other => panic!("expected a bare column key, got {other:?}"),
        })
        .collect();
    assert_eq!(names, ["n", "id"]);
}

/// The scalar joins above the WHERE joins, so it reads only the rows WHERE
/// keeps. A WHERE scalar of the same text takes its own qualifier.
#[test]
fn a_select_list_scalar_joins_above_the_where_joins() {
    let plan = plan_select_sql(
        "SELECT u.id, (SELECT count(*) FROM orders) AS n FROM users u \
         WHERE u.id IN (SELECT t.user_id FROM tags t)",
    );
    let (join_type, _, left, _) = join_parts(&plan);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert_eq!(join_parts(left).0, JoinType::Semi);

    let sub = "(SELECT avg(amount) FROM orders)";
    let plan = plan_select_sql(&format!(
        "SELECT {sub} AS a FROM orders WHERE amount > {sub}"
    ));
    let (join_type, _, left, _) = join_parts(&plan);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert_eq!(join_parts(left).0, JoinType::ScalarCross);
    assert_ne!(side_qualifier(&plan), side_qualifier(left));
}

/// Under GROUP BY the scalar joins above the aggregate, keyed on the group
/// rows' key. ORDER BY lands on the tail, by a key or by the scalar alias.
#[test]
fn a_grouped_scalar_joins_above_the_aggregate() {
    for (order, reads_value) in [("o.cust_id", false), ("name", true)] {
        let plan = plan_select_sql(&format!(
            "SELECT o.cust_id, (SELECT u.name FROM users u WHERE u.id = o.cust_id) AS name \
             FROM orders o GROUP BY o.cust_id ORDER BY {order}"
        ));
        let (input, projection, sort_keys) = tail_parts(&plan);
        let (join_type, on, left, _) = join_parts(input);
        assert_eq!(join_type, JoinType::ScalarLeft);
        assert_eq!(on, [("cust_id".to_string(), CORR_0.to_string())]);
        assert!(matches!(left, SqlPlan::Aggregate { .. }), "{left:?}");
        assert!(matches!(&projection[0], Projection::Column(name) if name == "cust_id"));
        assert!(
            matches!(&projection[1], Projection::Computed { expr, .. } if reads_scalar_value(expr)),
            "{projection:?}"
        );
        let [key] = sort_keys else {
            panic!("expected one sort key, got {sort_keys:?}");
        };
        if reads_value {
            assert!(reads_scalar_value(&key.expr), "{key:?}");
        } else {
            assert!(
                matches!(&key.expr, SqlExpr::Column { table: None, name } if name == "cust_id"),
                "{key:?}"
            );
        }
    }
}

/// An aggregate without GROUP BY keeps one row. The scalar joins above it.
#[test]
fn an_ungrouped_aggregate_keeps_one_row_beside_the_scalar() {
    let plan = plan_select_sql("SELECT count(*), (SELECT max(amount) FROM orders) AS m FROM users");
    let (input, projection, _) = tail_parts(&plan);
    let (join_type, _, left, _) = join_parts(input);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert!(
        matches!(left, SqlPlan::Aggregate { group_by, .. } if group_by.is_empty()),
        "{left:?}"
    );
    assert!(matches!(&projection[0], Projection::Column(name) if name == "count(*)"));
}

/// A scalar that reads an outer column no GROUP BY key carries is the
/// PostgreSQL grouping error.
#[test]
fn an_ungrouped_outer_column_is_a_grouping_error() {
    for sql in [
        "SELECT o.cust_id, (SELECT u.name FROM users u WHERE u.id = o.k) \
         FROM orders o GROUP BY o.cust_id",
        "SELECT count(*), (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) \
         FROM users u",
    ] {
        match try_plan_select_sql(sql) {
            Err(SqlError::UngroupedColumn { .. }) => {}
            other => panic!("{sql}: expected 42803, got {other:?}"),
        }
    }
}

/// A subquery of two columns used as an expression is a syntax error.
#[test]
fn a_two_column_subquery_is_a_syntax_error() {
    match try_plan_select_sql("SELECT (SELECT id, amount FROM orders) FROM users") {
        Err(SqlError::Parse { detail }) => assert!(detail.contains("one column"), "{detail}"),
        other => panic!("expected 42601, got {other:?}"),
    }
}

/// A SELECT with no FROM clause joins its scalar above one constant row.
#[test]
fn a_from_less_scalar_joins_a_constant_row() {
    let plan = plan_select_sql("SELECT (SELECT max(amount) FROM orders) + 1 AS m");
    let (join_type, on, left, projection) = join_parts(&plan);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert!(on.is_empty());
    assert!(
        matches!(left, SqlPlan::ConstantResult { columns, .. } if columns.is_empty()),
        "{left:?}"
    );
    assert!(
        matches!(projection, [Projection::Computed { alias, .. }] if alias == "m"),
        "{projection:?}"
    );
}

/// DISTINCT ON over the joined group rows ranks each key's rows and keeps
/// the first. A key both DISTINCT ON and ORDER BY name reads one field.
#[test]
fn a_grouped_distinct_on_keeps_the_first_row_per_key() {
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (s) o.cust_id, \
         (SELECT count(*) FROM tags t WHERE t.user_id = o.cust_id) AS s \
         FROM orders o GROUP BY o.cust_id ORDER BY s, o.cust_id",
    );
    let (ranked, projection, sort_keys) = tail_parts(&plan);
    assert_eq!(projection.len(), 2, "{projection:?}");
    assert_eq!(sort_keys.len(), 2, "{sort_keys:?}");
    let rendered = format!("{ranked:?}");
    assert!(rendered.contains("row_number"), "{rendered}");
    let (rows, _, _) = tail_parts(ranked);
    let (joined, keyed, _) = tail_parts(rows);
    assert_eq!(join_parts(joined).0, JoinType::ScalarLeft);
    let keys: Vec<&str> = keyed
        .iter()
        .filter_map(|entry| match entry {
            Projection::Computed { alias, .. } if alias.starts_with("\0\0distinct_key_") => {
                Some(alias.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(keys, ["\0\0distinct_key_0", "\0\0distinct_key_1"]);
}

/// An aggregate only ORDER BY names joins the grouped plan under a working
/// key, and the tail sorts by it. No output column shows it.
#[test]
fn an_order_by_only_aggregate_rides_a_working_key() {
    let plan = plan_select_sql(
        "SELECT o.cust_id, (SELECT u.name FROM users u WHERE u.id = o.cust_id) AS name \
         FROM orders o GROUP BY o.cust_id ORDER BY max(o.amount) DESC",
    );
    let (input, projection, sort_keys) = tail_parts(&plan);
    let (_, _, left, _) = join_parts(input);
    let SqlPlan::Aggregate { aggregates, .. } = left else {
        panic!("expected the aggregate, got {left:?}");
    };
    let hidden = aggregates.last().map(|a| a.alias.as_str());
    assert_eq!(hidden, Some("\0\0key_aggregate_0"));
    assert!(
        matches!(
            sort_keys,
            [SortKey { expr: SqlExpr::Column { table: None, name }, ascending: false, .. }]
                if name == "\0\0key_aggregate_0"
        ),
        "{sort_keys:?}"
    );
    assert_eq!(projection.len(), 2, "{projection:?}");
}
