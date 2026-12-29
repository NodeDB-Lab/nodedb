// SPDX-License-Identifier: Apache-2.0

//! Correlated scalar, IN and NOT IN subqueries in WHERE.
//!
//! Each plans its inner query once, decorrelated, and joins it on the
//! correlation keys: a scalar as a scalar left join, IN as a semi join, and
//! NOT IN as a correlated null-aware anti join with the value key last.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::error::SqlError;
use crate::types::*;

const CORR_0: &str = "\0\0corr_0";
const IN_VALUE: &str = "\0\0in_value";

/// The join at the root of `plan`, with its type, keys and filters.
fn root_join(plan: &SqlPlan) -> (JoinType, &[(String, String)], &[Filter], &SqlPlan) {
    match plan {
        SqlPlan::Join {
            join_type,
            on,
            filters,
            right,
            ..
        } => (
            *join_type,
            on.as_slice(),
            filters.as_slice(),
            right.as_ref(),
        ),
        other => panic!("expected a join, got {other:?}"),
    }
}

fn pair(outer: &str, inner: &str) -> (String, String) {
    (outer.to_string(), inner.to_string())
}

/// A correlated aggregate scalar is a scalar left join keyed on the outer
/// column and the correlation key. The join holds the comparison.
#[test]
fn a_correlated_scalar_plans_a_scalar_left_join() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u \
         WHERE 20 < (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id)",
    );
    let (join_type, on, filters, right) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(join_type.as_str(), "scalar_left");
    assert_eq!(on, [pair("id", CORR_0)]);
    assert_eq!(filters.len(), 1, "{plan:?}");
    // The inner side groups by the correlation column.
    let rendered = format!("{right:?}");
    assert!(rendered.contains("Aggregate"), "{rendered}");
    assert!(rendered.contains("corr_0"), "{rendered}");
}

/// The subquery on the left of the comparison plans as it does on the
/// right, correlated or not.
#[test]
fn a_scalar_on_the_left_plans_like_one_on_the_right() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u \
         WHERE (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) > 20",
    );
    let (join_type, _, filters, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(filters.len(), 1);

    let plan = plan_select_sql(
        "SELECT user_id FROM orders WHERE (SELECT avg(amount) FROM orders) < amount",
    );
    let (join_type, on, filters, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert!(on.is_empty());
    assert_eq!(filters.len(), 1, "{plan:?}");
}

/// A literal compared with an uncorrelated scalar runs on the joined rows,
/// not on the scan, which lacks the scalar's value.
#[test]
fn a_literal_comparison_with_a_scalar_runs_on_the_joined_rows() {
    let plan =
        plan_select_sql("SELECT user_id FROM orders WHERE 20 < (SELECT avg(amount) FROM orders)");
    let SqlPlan::Join { left, filters, .. } = &plan else {
        panic!("expected a join, got {plan:?}");
    };
    assert_eq!(filters.len(), 1, "{plan:?}");
    let SqlPlan::Scan {
        filters: scan_filters,
        ..
    } = left.as_ref()
    else {
        panic!("expected a scan on the join left");
    };
    assert!(scan_filters.is_empty(), "{scan_filters:?}");
}

/// A count compares through its empty-input value: an outer row with no
/// inner rows reads 0, so the comparison reads the presence marker.
#[test]
fn a_count_scalar_reads_zero_for_an_absent_group() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u \
         WHERE 0 = (SELECT count(*) FROM tags t WHERE t.user_id = u.id)",
    );
    let (join_type, on, filters, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(on, [pair("id", CORR_0)]);
    let rendered = format!("{filters:?}");
    assert!(rendered.contains("scalar_present"), "{rendered}");
    assert!(rendered.contains("Case"), "{rendered}");

    // `max` over no rows is NULL, so no presence marker is read.
    let plan = plan_select_sql(
        "SELECT u.id FROM users u \
         WHERE 0 = (SELECT max(t.n) FROM tags t WHERE t.user_id = u.id)",
    );
    let (_, _, filters, _) = root_join(&plan);
    assert!(!format!("{filters:?}").contains("scalar_present"));
}

/// An IN over an ungrouped aggregate compares with its one value.
#[test]
fn an_in_over_an_aggregate_plans_a_scalar_comparison() {
    for sql in [
        "SELECT k FROM orders o WHERE o.amount IN \
         (SELECT max(o2.amount) FROM orders o2 WHERE o2.cust_id = o.cust_id)",
        "SELECT k FROM orders o WHERE o.amount NOT IN \
         (SELECT max(o2.amount) FROM orders o2 WHERE o2.cust_id = o.cust_id)",
    ] {
        let plan = plan_select_sql(sql);
        let (join_type, on, filters, _) = root_join(&plan);
        assert_eq!(join_type, JoinType::ScalarLeft, "{sql}");
        assert_eq!(on, [pair("cust_id", CORR_0)], "{sql}");
        assert_eq!(filters.len(), 1, "{sql}");
    }
}

/// A correlated IN is a semi join and a correlated NOT IN a correlated
/// null-aware anti join, each keyed on the correlation then the value.
#[test]
fn a_correlated_in_joins_on_the_correlation_then_the_value() {
    let plan = plan_select_sql(
        "SELECT k FROM orders o WHERE o.amount IN \
         (SELECT o2.amount + 15 AS v FROM orders o2 WHERE o2.cust_id = o.cust_id)",
    );
    let (join_type, on, _, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::Semi);
    assert_eq!(on, [pair("cust_id", CORR_0), pair("amount", IN_VALUE)]);

    let plan = plan_select_sql(
        "SELECT u.id FROM users u WHERE u.name NOT IN \
         (SELECT t.tag FROM tags t WHERE t.user_id = u.id)",
    );
    let (join_type, on, _, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::AntiNullAwareCorrelated);
    assert_eq!(join_type.as_str(), "anti_null_aware_correlated");
    assert_eq!(on, [pair("id", CORR_0), pair("name", IN_VALUE)]);
}

/// An alias hides the inner table's name, so `orders.cust_id` correlates
/// with the outer `orders`.
#[test]
fn a_hidden_table_name_correlates_with_the_outer_query() {
    let plan = plan_select_sql(
        "SELECT k FROM orders WHERE amount < \
         (SELECT avg(amount) FROM orders o2 WHERE o2.cust_id = orders.cust_id)",
    );
    let (join_type, on, _, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(on, [pair("cust_id", CORR_0)]);
}

/// `ORDER BY ... LIMIT 1` keeps each key's first row.
#[test]
fn a_first_row_scalar_keeps_one_row_per_key() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u WHERE 25 < \
         (SELECT o.amount FROM orders o WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1)",
    );
    let (join_type, on, _, right) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarLeft);
    assert_eq!(on, [pair("id", CORR_0)]);
    assert!(format!("{right:?}").contains("row_number"), "{right:?}");
}

fn refusal(sql: &str) -> String {
    match try_plan_select_sql(sql) {
        Err(SqlError::FeatureNotSupported { detail }) => detail,
        other => panic!("{sql}: expected 0A000, got {other:?}"),
    }
}

/// A row bound other than LIMIT 1 over rows, and a correlated inequality,
/// are typed refusals.
#[test]
fn unsupported_correlated_shapes_are_refused() {
    let limit = refusal(
        "SELECT u.id FROM users u WHERE 5 < \
         (SELECT o.amount FROM orders o WHERE o.cust_id = u.id LIMIT 2)",
    );
    assert!(limit.contains("LIMIT"), "{limit}");
    let inequality = refusal(
        "SELECT u.id FROM users u WHERE 5 < \
         (SELECT max(o.amount) FROM orders o WHERE o.cust_id > u.id)",
    );
    assert!(
        inequality.contains("inside a scalar subquery"),
        "{inequality}"
    );
    let in_limit = refusal(
        "SELECT u.id FROM users u WHERE u.name IN \
         (SELECT t.tag FROM tags t WHERE t.user_id = u.id LIMIT 1)",
    );
    assert!(in_limit.contains("inside IN"), "{in_limit}");
}

/// A scalar subquery in the SELECT list never makes the outer query an
/// aggregate. It joins above the outer rows as a scalar cross join.
#[test]
fn a_select_list_scalar_does_not_aggregate_the_outer_query() {
    let plan = plan_select_sql("SELECT (SELECT count(*) FROM orders) AS n FROM users");
    let (join_type, on, _, _) = root_join(&plan);
    assert_eq!(join_type, JoinType::ScalarCross);
    assert!(on.is_empty());
}

/// A WHERE conjunct that reads no scalar value stays on the outer scan,
/// below the scalar left join, so the join's per-row cardinality check sees
/// only the rows it keeps. The conjunct that reads the value moves to the
/// join.
#[test]
fn an_outer_only_conjunct_stays_below_the_scalar_join() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u WHERE u.id = 'u3' AND 5 < \
         (SELECT o.amount FROM orders o WHERE o.cust_id = u.id)",
    );
    let SqlPlan::Join {
        left,
        join_type,
        filters,
        ..
    } = &plan
    else {
        panic!("expected a join, got {plan:?}");
    };
    assert_eq!(*join_type, JoinType::ScalarLeft);
    assert_eq!(filters.len(), 1, "{plan:?}");
    assert!(
        format!("{filters:?}").contains("scalar_value"),
        "{filters:?}"
    );
    let SqlPlan::Scan {
        filters: scan_filters,
        ..
    } = left.as_ref()
    else {
        panic!("expected a scan on the join left, got {left:?}");
    };
    assert_eq!(scan_filters.len(), 1, "{scan_filters:?}");
    assert!(!format!("{scan_filters:?}").contains("scalar_value"));
}

/// Over joined FROM rows, the outer-only conjunct filters the join chain
/// below the scalar left join.
#[test]
fn an_outer_only_conjunct_filters_the_join_chain_below_the_scalar_join() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u JOIN tags t ON t.user_id = u.id \
         WHERE u.id = 'u3' AND 5 < (SELECT o.amount FROM orders o WHERE o.cust_id = u.id)",
    );
    let SqlPlan::Join {
        left,
        join_type,
        filters,
        ..
    } = &plan
    else {
        panic!("expected a join, got {plan:?}");
    };
    assert_eq!(*join_type, JoinType::ScalarLeft);
    assert!(
        format!("{filters:?}").contains("scalar_value"),
        "{filters:?}"
    );
    let SqlPlan::Join {
        filters: chain_filters,
        ..
    } = left.as_ref()
    else {
        panic!("expected the join chain on the left, got {left:?}");
    };
    assert_eq!(chain_filters.len(), 1, "{chain_filters:?}");
    assert!(!format!("{chain_filters:?}").contains("scalar_value"));
}

/// Uncorrelated `IN` and `NOT IN` preserve `ORDER BY`, `LIMIT`, `OFFSET`, and
/// `DISTINCT` on the build-side scan plan (including for self-subqueries and
/// `NOT IN` with null-aware anti join).
#[test]
fn uncorrelated_in_and_not_in_preserve_subquery_bounds_sort_and_distinct() {
    let plan = plan_select_sql(
        "SELECT id FROM orders WHERE id IN \
         (SELECT id FROM orders WHERE amount > 1 ORDER BY amount DESC LIMIT 1 OFFSET 2)",
    );
    let (join_type, on, _, right) = root_join(&plan);
    assert_eq!(join_type, JoinType::Semi);
    assert_eq!(on, [pair("id", "id")]);
    let SqlPlan::Scan {
        collection,
        limit,
        offset,
        sort_keys,
        distinct,
        filters,
        ..
    } = right
    else {
        panic!("expected right side to be a Scan, got {right:?}");
    };
    assert_eq!(collection, "orders");
    assert_eq!(*limit, Some(1));
    assert_eq!(*offset, 2);
    assert_eq!(sort_keys.len(), 1);
    assert!(!sort_keys[0].ascending);
    assert!(!distinct);
    assert_eq!(filters.len(), 1);

    let not_in = plan_select_sql(
        "SELECT id FROM products WHERE category NOT IN \
         (SELECT DISTINCT category FROM orders ORDER BY category LIMIT 1)",
    );
    let (join_type, on, _, right) = root_join(&not_in);
    assert_eq!(join_type, JoinType::AntiNullAware);
    assert_eq!(on, [pair("category", "category")]);
    let SqlPlan::Scan {
        limit,
        offset,
        sort_keys,
        distinct,
        ..
    } = right
    else {
        panic!("expected right side to be a Scan, got {right:?}");
    };
    assert_eq!(*limit, Some(1));
    assert_eq!(*offset, 0);
    assert_eq!(sort_keys.len(), 1);
    assert!(*distinct);

    // `DISTINCT` over an indexed predicate wraps `DocumentIndexLookup` in a
    // `Subquery` so deduplication and `LIMIT` run after the index fetch.
    let indexed_distinct = plan_select_sql(
        "SELECT id FROM docs WHERE id IN \
         (SELECT DISTINCT tag FROM tagged_embeddings WHERE tag = 'x' LIMIT 1)",
    );
    let (_, _, _, right) = root_join(&indexed_distinct);
    assert!(
        matches!(
            right,
            SqlPlan::Subquery {
                input,
                distinct: true,
                limit: Some(1),
                ..
            } if matches!(input.as_ref(), SqlPlan::DocumentIndexLookup(_))
        ),
        "expected Subquery(DocumentIndexLookup) with distinct+limit, got {right:?}"
    );
}

/// Uncorrelated `EXISTS` preserves `LIMIT` / `OFFSET` (such as `LIMIT 0` or
/// `OFFSET 3`), while correlated `EXISTS` strips a positive `LIMIT` (to avoid
/// dropping other outer groups), keeps `LIMIT 0`, and refuses `OFFSET > 0`.
#[test]
fn exists_handles_correlated_and_uncorrelated_bounds() {
    let uncorr = plan_select_sql(
        "SELECT id FROM users WHERE EXISTS (SELECT 1 FROM orders ORDER BY amount LIMIT 0 OFFSET 3)",
    );
    let (join_type, on, _, right) = root_join(&uncorr);
    assert_eq!(join_type, JoinType::Semi);
    assert!(on.is_empty());
    assert!(
        matches!(
            right,
            SqlPlan::Scan {
                limit: Some(0),
                offset: 3,
                ..
            }
        ),
        "uncorrelated EXISTS must keep LIMIT 0 and OFFSET 3, got {right:?}"
    );

    let corr_pos = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.cust_id = u.id LIMIT 1)",
    );
    let (join_type, on, _, right) = root_join(&corr_pos);
    assert_eq!(join_type, JoinType::Semi);
    assert_eq!(on, [pair("id", "cust_id")]);
    assert!(
        matches!(right, SqlPlan::Scan { limit: None, .. }),
        "correlated EXISTS with positive LIMIT must not bound globally, got {right:?}"
    );

    let corr_zero = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.cust_id = u.id LIMIT 0)",
    );
    let (_, _, _, right) = root_join(&corr_zero);
    assert!(
        matches!(right, SqlPlan::Scan { limit: Some(0), .. }),
        "correlated EXISTS with LIMIT 0 must keep LIMIT 0, got {right:?}"
    );

    let corr_offset = refusal(
        "SELECT u.id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.cust_id = u.id OFFSET 1)",
    );
    assert!(corr_offset.contains("OFFSET"), "{corr_offset}");
}

#[test]
fn uncorrelated_exists_over_ungrouped_aggregate_keeps_aggregate_and_having() {
    // Plain ungrouped aggregate must keep Aggregate (not Scan *) so an empty
    // table still produces 1 row and EXISTS returns true.
    let plan = plan_select_sql("SELECT id FROM users WHERE EXISTS (SELECT count(*) FROM orders)");
    let (join_type, on, _, right) = root_join(&plan);
    assert_eq!(join_type, JoinType::Semi);
    assert!(on.is_empty());
    assert!(
        matches!(
            right,
            SqlPlan::Aggregate {
                group_by,
                aggregates,
                having,
                ..
            } if group_by.is_empty() && aggregates.len() == 1 && having.is_empty()
        ),
        "expected ungrouped Aggregate for EXISTS (SELECT count(*)), got {right:?}"
    );

    // Uncorrelated HAVING count(*) > 0 keeps HAVING so empty input produces 0 rows.
    let filtered = plan_select_sql(
        "SELECT id FROM users WHERE EXISTS (SELECT count(*) FROM orders HAVING count(*) > 0)",
    );
    let (join_type, _, _, right) = root_join(&filtered);
    assert_eq!(join_type, JoinType::Semi);
    assert!(
        matches!(
            right,
            SqlPlan::Aggregate {
                group_by,
                aggregates,
                having,
                ..
            } if group_by.is_empty() && aggregates.len() == 1 && !having.is_empty()
        ),
        "expected ungrouped Aggregate with HAVING, got {right:?}"
    );

    // SELECT 1 HAVING count(*) = 0 must keep SELECT 1 rather than overwriting to * (42803).
    let hidden_agg = plan_select_sql(
        "SELECT id FROM users WHERE EXISTS (SELECT 1 FROM orders HAVING count(*) = 0)",
    );
    let (join_type, _, _, right) = root_join(&hidden_agg);
    assert_eq!(join_type, JoinType::Semi);
    let agg = match right {
        SqlPlan::Subquery { input, .. } => input.as_ref(),
        other => other,
    };
    assert!(
        matches!(
            agg,
            SqlPlan::Aggregate {
                group_by,
                aggregates,
                having,
                ..
            } if group_by.is_empty() && aggregates.len() == 1 && !having.is_empty()
        ),
        "expected ungrouped Aggregate with hidden aggregate in HAVING, got {right:?}"
    );
}

#[test]
fn correlated_exists_over_ungrouped_aggregate_handles_empty_group_semantics() {
    // Correlated EXISTS over ungrouped aggregate with no HAVING: empty group
    // produces 1 row, so EXISTS is true for every outer row (Anti join with HAVING FALSE).
    let always_true = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS \
         (SELECT count(*) FROM orders o WHERE o.cust_id = u.id)",
    );
    let (join_type, on, _, right) = root_join(&always_true);
    assert_eq!(join_type, JoinType::Anti);
    assert_eq!(on, [pair("id", CORR_0)]);
    assert!(
        matches!(right, SqlPlan::Aggregate { having, .. } if !having.is_empty()),
        "expected Aggregate with FALSE having for Anti complement, got {right:?}"
    );

    // NOT EXISTS flips to Semi with HAVING FALSE -> false for every outer row.
    let always_false = plan_select_sql(
        "SELECT u.id FROM users u WHERE NOT EXISTS \
         (SELECT count(*) FROM orders o WHERE o.cust_id = u.id)",
    );
    let (join_type, on, _, _) = root_join(&always_false);
    assert_eq!(join_type, JoinType::Semi);
    assert_eq!(on, [pair("id", CORR_0)]);

    // HAVING count(*) > 0 fails on empty group (0 > 0 is false): Semi join
    // grouped by correlation key with HAVING intact.
    let having_gt = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS \
         (SELECT count(*) FROM orders o WHERE o.cust_id = u.id HAVING count(*) > 0)",
    );
    let (join_type, on, _, right) = root_join(&having_gt);
    assert_eq!(join_type, JoinType::Semi);
    assert_eq!(on, [pair("id", CORR_0)]);
    assert!(
        matches!(right, SqlPlan::Aggregate { group_by, aggregates, having, .. }
            if !group_by.is_empty() && !aggregates.is_empty() && !having.is_empty()),
        "{right:?}"
    );

    // HAVING count(*) = 0 (or alias `HAVING cnt = 0`) is TRUE on empty group:
    // flips to Anti join with complemented HAVING.
    let having_zero = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS \
         (SELECT count(*) AS cnt FROM orders o WHERE o.cust_id = u.id HAVING cnt = 0)",
    );
    let (join_type, on, _, right) = root_join(&having_zero);
    assert_eq!(join_type, JoinType::Anti);
    assert_eq!(on, [pair("id", CORR_0)]);
    assert!(
        matches!(right, SqlPlan::Aggregate { group_by, aggregates, having, .. }
            if !group_by.is_empty() && !aggregates.is_empty() && !having.is_empty()),
        "{right:?}"
    );

    // LIMIT 0 overrides empty-group row emission: keeps Semi join and LIMIT 0.
    let limit_zero = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS \
         (SELECT count(*) FROM orders o WHERE o.cust_id = u.id LIMIT 0)",
    );
    let (join_type, on, _, right) = root_join(&limit_zero);
    assert_eq!(join_type, JoinType::Semi);
    assert_eq!(on, [pair("id", CORR_0)]);
    assert!(
        matches!(right, SqlPlan::Aggregate { limit: 0, .. }),
        "{right:?}"
    );

    // Illegal ungrouped column alongside aggregate inside correlated EXISTS is rejected.
    let bad_ungrouped = try_plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS \
         (SELECT o.amount, count(*) FROM orders o WHERE o.cust_id = u.id)",
    )
    .unwrap_err();
    assert!(
        matches!(bad_ungrouped, SqlError::UngroupedColumn { ref column } if column == "o.amount"),
        "expected UngroupedColumn for o.amount, got {bad_ungrouped:?}"
    );
}

#[test]
fn correlated_grouped_exists_having_reads_the_group_key_before_an_alias() {
    let plan = plan_select_sql(
        "SELECT u.id FROM users u WHERE EXISTS \
         (SELECT SUM(amount) AS status FROM orders o WHERE o.cust_id = u.id \
          GROUP BY status HAVING status = 'a')",
    );
    let (join_type, _, _, right) = root_join(&plan);
    assert_eq!(join_type, JoinType::Semi);
    let agg = match right {
        SqlPlan::Subquery { input, .. } => input.as_ref(),
        other => other,
    };
    let SqlPlan::Aggregate { having, .. } = agg else {
        panic!("expected an Aggregate, got {agg:?}");
    };
    let having = format!("{having:?}");
    assert!(
        having.contains("name: \"status\"") && !having.to_lowercase().contains("sum"),
        "HAVING must filter the group key `status`: {having}"
    );
}

/// A subquery inside an aggregate call joins below the groups, beside the
/// WHERE scalars. One outside it joins above them. A key can name the item.
#[test]
fn a_scalar_inside_an_aggregate_joins_below_the_groups() {
    for sql in [
        "SELECT cust_id, count(*) FILTER (WHERE amount > (SELECT min(age) FROM users)) AS c \
         FROM orders GROUP BY cust_id",
        "SELECT cust_id, sum(CASE WHEN amount > (SELECT min(age) FROM users) THEN 1 ELSE 0 END) \
         FROM orders GROUP BY cust_id",
        "SELECT cust_id, sum(amount) FILTER (WHERE amount > (SELECT min(age) FROM users)) \
         / count(*) AS r FROM orders GROUP BY cust_id ORDER BY cust_id",
        "SELECT cust_id, count(*) FILTER (WHERE amount > (SELECT min(age) FROM users)) AS c \
         FROM orders GROUP BY cust_id \
         ORDER BY count(*) FILTER (WHERE amount > (SELECT min(age) FROM users)) DESC, cust_id",
        "SELECT count(*) FILTER (WHERE amount > (SELECT min(age) FROM users)) AS c, \
         max(amount) + (SELECT count(*) FROM users) AS d \
         FROM orders WHERE amount < (SELECT max(age) FROM users)",
    ] {
        let rendered = format!("{:?}", plan_select_sql(sql));
        let (groups, scalar) = (
            rendered.find("Aggregate {"),
            rendered.find("join_type: ScalarCross"),
        );
        assert!(groups.is_some() && scalar.is_some(), "{sql}: {rendered}");
        assert!(groups < scalar, "{sql}: {rendered}");
    }
}
