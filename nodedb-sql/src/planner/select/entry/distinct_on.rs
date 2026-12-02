// SPDX-License-Identifier: Apache-2.0

//! `DISTINCT ON` keeps one row per group on every SELECT shape: one
//! collection, a GROUP BY, a CTE body and a derived table.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::error::SqlError;
use crate::types::*;

/// The ranking tail's window spec, found through any wrapping tail or CTE.
fn rank_window(plan: &SqlPlan) -> Option<&WindowSpec> {
    if let SqlPlan::Subquery {
        input,
        window_functions,
        ..
    } = plan
    {
        return window_functions
            .iter()
            .find(|spec| spec.function == "row_number")
            .or_else(|| rank_window(input));
    }
    if let SqlPlan::Cte(CtePlan { definitions, outer }) = plan {
        return definitions
            .iter()
            .find_map(|(_, body)| rank_window(body))
            .or_else(|| rank_window(outer));
    }
    None
}

/// The two tails over `plan`'s ranked input: the keeping tail, then the
/// ranking tail's input.
fn kept_and_ranked_input(plan: &SqlPlan) -> (&SqlPlan, &SqlPlan) {
    let SqlPlan::Subquery { input, filters, .. } = plan else {
        panic!("expected the keeping tail, got {plan:?}");
    };
    assert_eq!(filters.len(), 1, "{plan:?}");
    let SqlPlan::Subquery {
        input: ranked_input,
        window_functions,
        ..
    } = input.as_ref()
    else {
        panic!("expected the ranking tail, got {plan:?}");
    };
    assert_eq!(window_functions.len(), 1, "{plan:?}");
    (plan, ranked_input.as_ref())
}

#[test]
fn a_single_table_distinct_on_ranks_the_stored_rows() {
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders \
         ORDER BY cust_id, amount DESC LIMIT 2",
    );
    let (kept, ranked_input) = kept_and_ranked_input(&plan);
    let SqlPlan::Subquery {
        sort_keys, limit, ..
    } = kept
    else {
        panic!("expected the keeping tail, got {plan:?}");
    };
    // The query's ORDER BY and LIMIT apply to the kept rows.
    assert_eq!(sort_keys.len(), 2, "{plan:?}");
    assert_eq!(*limit, Some(2), "{plan:?}");
    let SqlPlan::Scan {
        projection,
        distinct,
        sort_keys,
        limit,
        ..
    } = ranked_input
    else {
        panic!("expected a scan of every stored field, got {plan:?}");
    };
    assert!(projection.is_empty(), "{plan:?}");
    assert!(!distinct, "{plan:?}");
    assert!(sort_keys.is_empty() && limit.is_none(), "{plan:?}");
    let spec = rank_window(&plan).expect("rank window");
    assert_eq!(spec.partition_by.len(), 1, "{plan:?}");
    assert_eq!(spec.order_by.len(), 2, "{plan:?}");
    assert!(!spec.order_by[1].ascending, "{plan:?}");
}

#[test]
fn distinct_on_without_order_by_keeps_any_row_per_group() {
    let plan = plan_select_sql("SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders");
    let spec = rank_window(&plan).expect("rank window");
    assert!(spec.order_by.is_empty(), "{plan:?}");
}

#[test]
fn keys_that_do_not_lead_the_order_by_are_refused() {
    for sql in [
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders ORDER BY amount",
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders ORDER BY amount, cust_id",
        "SELECT DISTINCT ON (cust_id, k) cust_id, amount FROM orders ORDER BY cust_id, amount",
        "SELECT DISTINCT ON (cust_id) cust_id, count(*) AS n FROM orders \
         GROUP BY cust_id, k ORDER BY n",
    ] {
        let error = try_plan_select_sql(sql);
        assert!(
            matches!(error, Err(SqlError::InvalidColumnReference { .. })),
            "{sql}: {error:?}"
        );
    }
}

#[test]
fn keys_matching_the_order_by_in_any_order_plan() {
    for sql in [
        "SELECT DISTINCT ON (cust_id, k) cust_id, k FROM orders ORDER BY k, cust_id, amount",
        "SELECT DISTINCT ON (cust_id, k) cust_id, k FROM orders ORDER BY cust_id",
        // A qualified key names the same stored field as a bare one.
        "SELECT DISTINCT ON (o.cust_id) o.cust_id FROM orders o ORDER BY cust_id, o.amount",
        // A position names a SELECT item and an alias names its expression.
        "SELECT DISTINCT ON (1) cust_id, amount FROM orders ORDER BY cust_id, amount",
        "SELECT DISTINCT ON (c) cust_id AS c, amount FROM orders ORDER BY cust_id, amount",
    ] {
        let plan = try_plan_select_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert!(rank_window(&plan).is_some(), "{sql}: {plan:?}");
    }
}

#[test]
fn an_alias_key_ranks_by_its_expression() {
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (bucket) amount / 10 AS bucket, amount FROM orders \
         ORDER BY bucket, amount",
    );
    let spec = rank_window(&plan).expect("rank window");
    assert!(
        matches!(spec.partition_by[0], SqlExpr::BinaryOp { .. }),
        "{plan:?}"
    );
    assert!(
        matches!(spec.order_by[0].expr, SqlExpr::BinaryOp { .. }),
        "{plan:?}"
    );
}

#[test]
fn distinct_on_over_groups_ranks_the_group_rows() {
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (cust_id) cust_id, k, count(*) AS n FROM orders \
         GROUP BY cust_id, k ORDER BY cust_id, n DESC LIMIT 5",
    );
    let (kept, ranked_input) = kept_and_ranked_input(&plan);
    let SqlPlan::Subquery {
        sort_keys,
        limit,
        projection,
        ..
    } = kept
    else {
        panic!("expected the keeping tail, got {plan:?}");
    };
    assert_eq!(sort_keys.len(), 2, "{plan:?}");
    assert_eq!(*limit, Some(5), "{plan:?}");
    assert_eq!(projection.len(), 3, "{plan:?}");
    assert!(
        matches!(ranked_input, SqlPlan::Aggregate { sort_keys, .. } if sort_keys.is_empty()),
        "{plan:?}"
    );
    let spec = rank_window(&plan).expect("rank window");
    assert_eq!(spec.partition_by.len(), 1, "{plan:?}");
    assert_eq!(spec.order_by.len(), 2, "{plan:?}");
}

#[test]
fn distinct_over_groups_removes_duplicate_group_rows() {
    let plan = plan_select_sql(
        "SELECT DISTINCT cust_id FROM orders GROUP BY cust_id, k ORDER BY cust_id LIMIT 3",
    );
    let SqlPlan::Subquery {
        input,
        distinct,
        limit,
        projection,
        ..
    } = &plan
    else {
        panic!("expected a DISTINCT tail, got {plan:?}");
    };
    assert!(*distinct, "{plan:?}");
    assert_eq!(*limit, Some(3), "{plan:?}");
    assert_eq!(projection.len(), 1, "{plan:?}");
    // The groups sort before the tail removes duplicates, and the tail cuts.
    assert!(
        matches!(input.as_ref(), SqlPlan::Aggregate { sort_keys, .. } if sort_keys.len() == 1),
        "{plan:?}"
    );
}

#[test]
fn distinct_on_in_a_cte_body_or_derived_table_ranks_its_rows() {
    for sql in [
        "WITH c AS (SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders \
         ORDER BY cust_id, amount) SELECT cust_id, amount FROM c",
        "SELECT t.cust_id, t.amount FROM (SELECT DISTINCT ON (cust_id) cust_id, amount \
         FROM orders ORDER BY cust_id, amount) AS t",
        "SELECT DISTINCT ON (t.cust_id) t.cust_id, t.amount FROM (SELECT cust_id, amount \
         FROM orders) AS t ORDER BY t.cust_id, t.amount",
        "SELECT id FROM users WHERE id IN (SELECT DISTINCT ON (cust_id) cust_id FROM orders \
         ORDER BY cust_id, amount)",
    ] {
        let plan = try_plan_select_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let rendered = format!("{plan:?}");
        assert!(rendered.contains("row_number"), "{sql}: {plan:?}");
    }
}

#[test]
fn select_all_keeps_duplicates() {
    let plan = plan_select_sql("SELECT ALL cust_id FROM orders");
    assert!(
        matches!(
            plan,
            SqlPlan::Scan {
                distinct: false,
                ..
            }
        ),
        "{plan:?}"
    );
}

/// A WHERE subquery joins around the scan, and the join keys each field
/// `orders.<column>`. The ranking and the query's ORDER BY name them so.
#[test]
fn distinct_on_over_a_where_subquery_names_the_joined_fields() {
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders \
         WHERE cust_id IN (SELECT id FROM users) ORDER BY cust_id, amount DESC",
    );
    let (kept, ranked_input) = kept_and_ranked_input(&plan);
    assert!(
        matches!(
            ranked_input,
            SqlPlan::Join {
                join_type: JoinType::Semi,
                ..
            }
        ),
        "{plan:?}"
    );
    let qualified = |expr: &SqlExpr| matches!(expr, SqlExpr::Column { table: Some(table), .. } if table == "orders");
    let spec = rank_window(&plan).expect("rank window");
    assert!(qualified(&spec.partition_by[0]), "{plan:?}");
    assert!(spec.order_by.iter().all(|k| qualified(&k.expr)), "{plan:?}");
    let SqlPlan::Subquery { sort_keys, .. } = kept else {
        panic!("expected the keeping tail, got {plan:?}");
    };
    assert!(sort_keys.iter().all(|k| qualified(&k.expr)), "{plan:?}");
}

/// The first window tail under `plan`, through any wrapping tail: the tail
/// that evaluates a window other than the `DISTINCT ON` ranking.
fn select_list_window_tail(plan: &SqlPlan) -> Option<(&SqlPlan, &[WindowSpec])> {
    let SqlPlan::Subquery {
        input,
        window_functions,
        ..
    } = plan
    else {
        return None;
    };
    if window_functions
        .iter()
        .any(|spec| spec.function == "row_number" && spec.alias == "rn")
    {
        return Some((input.as_ref(), window_functions.as_slice()));
    }
    select_list_window_tail(input)
}

/// A WHERE subquery drops rows before a window reads them. The window then
/// evaluates in a tail over the joined rows, never in the scan, and names
/// the joined fields `orders.<column>`.
#[test]
fn a_window_over_a_where_subquery_reads_the_joined_rows() {
    for sql in [
        "SELECT DISTINCT ON (cust_id) cust_id, row_number() OVER (ORDER BY amount) AS rn \
         FROM orders WHERE cust_id IN (SELECT id FROM users) ORDER BY cust_id, rn",
        "SELECT amount, row_number() OVER (ORDER BY amount) AS rn FROM orders \
         WHERE cust_id IN (SELECT id FROM users) ORDER BY rn",
        "SELECT amount, row_number() OVER (ORDER BY amount) AS rn FROM orders \
         WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = orders.cust_id)",
    ] {
        let plan = try_plan_select_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let (input, windows) =
            select_list_window_tail(&plan).unwrap_or_else(|| panic!("{sql}: {plan:?}"));
        let SqlPlan::Join { left, .. } = input else {
            panic!("{sql}: expected the window tail over the join, got {plan:?}");
        };
        assert!(
            matches!(left.as_ref(), SqlPlan::Scan { window_functions, .. } if window_functions.is_empty()),
            "{sql}: {plan:?}"
        );
        assert!(
            matches!(
                &windows[0].order_by[0].expr,
                SqlExpr::Column { table: Some(table), .. } if table == "orders"
            ),
            "{sql}: {plan:?}"
        );
    }
    // The DISTINCT ON ranking reads the window's value as a column.
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (cust_id) cust_id, row_number() OVER (ORDER BY amount) AS rn \
         FROM orders WHERE cust_id IN (SELECT id FROM users) ORDER BY cust_id, rn",
    );
    let spec = rank_window(&plan).expect("rank window");
    assert!(
        matches!(&spec.order_by[1].expr, SqlExpr::Column { table: None, name } if name == "rn"),
        "{plan:?}"
    );
    // The kept row reads the window's value. It never evaluates the call.
    for sql in [
        "SELECT DISTINCT ON (cust_id) cust_id, row_number() OVER (ORDER BY amount) AS rn \
         FROM orders WHERE cust_id IN (SELECT id FROM users) ORDER BY cust_id",
        "SELECT DISTINCT ON (cust_id) cust_id, row_number() OVER (ORDER BY amount) AS rn \
         FROM orders ORDER BY cust_id",
    ] {
        let plan = plan_select_sql(sql);
        let SqlPlan::Subquery { projection, .. } = &plan else {
            panic!("{sql}: expected the keeping tail, got {plan:?}");
        };
        assert!(
            projection.iter().any(|p| matches!(
                p,
                Projection::Computed { expr: SqlExpr::Column { table: None, name }, alias }
                    if name == "rn" && alias == "rn"
            )),
            "{sql}: {plan:?}"
        );
    }
}

/// A strict collection keeps one row per key too: the scan reads every
/// stored row, never a plain DISTINCT over the SELECT list.
#[test]
fn a_strict_single_table_distinct_on_ranks_instead_of_deduplicating() {
    let plan = plan_select_sql(
        "SELECT DISTINCT ON (title) title, views FROM articles ORDER BY title, views DESC",
    );
    let (_, ranked_input) = kept_and_ranked_input(&plan);
    let SqlPlan::Scan { distinct, .. } = ranked_input else {
        panic!("expected a scan of every stored field, got {plan:?}");
    };
    assert!(!distinct, "{plan:?}");
    let spec = rank_window(&plan).expect("rank window");
    assert_eq!(spec.partition_by.len(), 1, "{plan:?}");
    assert_eq!(spec.order_by.len(), 2, "{plan:?}");
    assert!(!spec.order_by[1].ascending, "{plan:?}");
}
