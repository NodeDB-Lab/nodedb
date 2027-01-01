// SPDX-License-Identifier: Apache-2.0

//! HAVING and ORDER BY over a computed GROUP BY key read the key's
//! `group_{index}` row column, at any expression depth.

use super::fixtures::{plan_select_sql, try_plan_select_sql};
use crate::error::SqlError;
use crate::types::*;

/// The HAVING filters and sort keys of `sql`, rendered.
fn having_and_sort(sql: &str) -> (String, String) {
    let plan = plan_select_sql(sql);
    let SqlPlan::Aggregate {
        having, sort_keys, ..
    } = plan
    else {
        panic!("expected Aggregate, got {plan:?}");
    };
    (format!("{having:?}"), format!("{sort_keys:?}"))
}

/// Whether `rendered` reads the computed key and none of its input columns.
fn reads_the_key(rendered: &str, input: &str) -> bool {
    rendered.contains("name: \"group_0\"") && !rendered.contains(&format!("name: \"{input}\""))
}

#[test]
fn having_binds_a_computed_key_in_every_form() {
    for (relation, column) in [("orders", "status"), ("articles", "title")] {
        for having in [
            format!("lower({column}) = 'x'"),
            "l = 'x'".to_string(),
            format!("LOWER({relation}.{column}) = 'x'"),
            format!("lower({column}) || 'a' = 'xa'"),
            format!("length(lower({column})) > 1"),
        ] {
            for group_by in [format!("lower({column})"), "1".to_string(), "l".to_string()] {
                let sql = format!(
                    "SELECT lower({column}) AS l, count(*) FROM {relation} \
                     GROUP BY {group_by} HAVING {having}"
                );
                let (rendered, _) = having_and_sort(&sql);
                assert!(reads_the_key(&rendered, column), "{sql}: {rendered}");
            }
        }
    }
}

#[test]
fn order_by_binds_a_computed_key_at_any_depth() {
    for (relation, column) in [("orders", "status"), ("articles", "title")] {
        for order_by in [
            format!("lower({column})"),
            format!("length(lower({column}))"),
            format!("lower({relation}.{column}) || 'a'"),
        ] {
            let sql = format!(
                "SELECT lower({column}) AS l, count(*) FROM {relation} \
                 GROUP BY lower({column}) ORDER BY {order_by}"
            );
            let (_, rendered) = having_and_sort(&sql);
            assert!(reads_the_key(&rendered, column), "{sql}: {rendered}");
        }
    }
}

#[test]
fn a_column_neither_grouped_nor_aggregated_is_a_grouping_error() {
    for (relation, column) in [("orders", "status"), ("articles", "title")] {
        let sql = format!(
            "SELECT lower({column}) AS l, count(*) FROM {relation} \
             GROUP BY lower({column}) HAVING {column} = 'x'"
        );
        assert_eq!(
            try_plan_select_sql(&sql).map(|_| ()),
            Err(SqlError::UngroupedColumn {
                column: format!("{relation}.{column}")
            }),
            "{sql}"
        );
    }
}

#[test]
fn a_plain_column_key_and_an_aggregate_stay_readable() {
    let (rendered, _) = having_and_sort(
        "SELECT title, count(*) FROM articles GROUP BY title \
         HAVING title <> 'Go' AND count(*) > 1",
    );
    assert!(rendered.contains("name: \"title\""), "{rendered}");
    assert!(rendered.contains("count(*)"), "{rendered}");
}

/// The GROUP BY keys of `sql`'s aggregate, rendered.
fn group_keys(sql: &str) -> Vec<String> {
    let plan = plan_select_sql(sql);
    let SqlPlan::Aggregate { group_by, .. } = plan else {
        panic!("expected Aggregate, got {plan:?}");
    };
    group_by.iter().map(|key| format!("{key:?}")).collect()
}

#[test]
fn group_by_all_groups_by_each_item_without_an_aggregate() {
    let keys = group_keys("SELECT lower(status) AS l, count(*), user_id FROM orders GROUP BY ALL");
    assert_eq!(keys.len(), 2, "{keys:?}");
    assert!(keys[0].contains("\"lower\""), "{keys:?}");
    assert!(keys[1].contains("\"user_id\""), "{keys:?}");
}

#[test]
fn group_by_all_over_aggregates_only_is_one_group() {
    assert!(group_keys("SELECT count(*), sum(amount) FROM orders GROUP BY ALL").is_empty());
}

#[test]
fn group_by_all_binds_having_and_order_by_to_its_keys() {
    let (having, sort) = having_and_sort(
        "SELECT lower(status) AS l, count(*) FROM orders GROUP BY ALL \
         HAVING l = 'x' ORDER BY length(lower(status))",
    );
    assert!(reads_the_key(&having, "status"), "{having}");
    assert!(reads_the_key(&sort, "status"), "{sort}");
}

#[test]
fn group_by_all_lists_a_strict_star_and_refuses_an_open_one() {
    let keys = group_keys("SELECT *, count(*) FROM articles GROUP BY ALL");
    assert_eq!(keys.len(), 3, "{keys:?}");
    assert!(matches!(
        try_plan_select_sql("SELECT *, count(*) FROM orders GROUP BY ALL"),
        Err(SqlError::FeatureNotSupported { .. })
    ));
}

/// An aggregate is no group key, so a key that shares its alias is a column
/// of the input. `users` declares no such column.
#[test]
fn a_group_key_named_like_an_aggregate_alias_is_the_column() {
    for key in ["region", "u.region"] {
        let sql = format!("SELECT count(*) AS region FROM users u GROUP BY {key}");
        let keys = group_keys(&sql);
        assert_eq!(keys.len(), 1, "{sql}: {keys:?}");
        assert!(
            keys[0].starts_with("Column") && keys[0].contains("region"),
            "{sql}: {keys:?}"
        );
    }
}
