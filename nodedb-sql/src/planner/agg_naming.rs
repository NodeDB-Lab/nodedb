// SPDX-License-Identifier: Apache-2.0

//! Canonical output names for aggregate expressions.
//!
//! One aggregate has two names: the *canonical* key it is computed and stored
//! under in a finalized group row (`sum(amount)`), and the *user alias* the
//! client sees (`SELECT SUM(amount) AS total`). The rename to the user alias
//! happens last, after HAVING has filtered, so anything that has to address an
//! aggregate mid-pipeline must use the canonical key. Deriving that key in one
//! place keeps the planner's HAVING rewrite and the physical spec builder from
//! drifting into two different names for the same column.

use crate::types::{AggregateExpr, SqlExpr};

/// The accumulator name for an aggregate, accounting for `DISTINCT`.
pub fn aggregate_function_name(a: &AggregateExpr) -> String {
    if !a.distinct {
        return a.function.clone();
    }
    match a.function.as_str() {
        "count" => "count_distinct".into(),
        "array_agg" => "array_agg_distinct".into(),
        // SUM(DISTINCT col) / AVG(DISTINCT col) route to a dedicated
        // accumulator that dedupes input values before summing. The plain
        // "sum"/"avg" accumulator does not dedupe, so without this remap
        // `DISTINCT` would be silently ignored.
        "sum" => "sum_distinct".into(),
        "avg" => "avg_distinct".into(),
        // MIN(DISTINCT) and MAX(DISTINCT) yield the same result as their
        // non-distinct counterparts (the smallest / largest value is the same
        // whether or not duplicates are deduped), so we accept the DISTINCT
        // modifier but route to the regular accumulator.
        _ => a.function.clone(),
    }
}

/// The field name an aggregate accumulates over: the bare column when the
/// argument is one, and `*` for a wildcard or a computed argument (which the
/// accumulator receives as an expression rather than a field).
pub fn aggregate_field_name(a: &AggregateExpr) -> String {
    a.args
        .first()
        .map(|arg| match arg {
            SqlExpr::Column { name, .. } => name.clone(),
            _ => "*".to_string(),
        })
        .unwrap_or_else(|| "*".to_string())
}

/// The canonical output-column key an aggregate's value is stored under in a
/// finalized group row.
///
/// A computed argument is named by its source text and a `FILTER` clause is
/// appended, so `SUM(a * 2)`, `SUM(b * 3)` and `COUNT(*) FILTER (WHERE ...)`
/// each land under their own key.
pub fn aggregate_output_key(a: &AggregateExpr) -> String {
    let arg = a.arg_text.clone().unwrap_or_else(|| {
        if a.args.len() > 1 {
            a.args
                .iter()
                .map(format_agg_arg_expr)
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            aggregate_field_name(a)
        }
    });
    let base = nodedb_query::agg_key::canonical_agg_key(&aggregate_function_name(a), &arg);
    match &a.filter_text {
        None => base,
        Some(text) => format!("{base} filter (where {text})"),
    }
}

fn format_agg_arg_expr(expr: &SqlExpr) -> String {
    match expr {
        SqlExpr::Column { name, .. } => name.to_lowercase(),
        SqlExpr::Wildcard => "*".to_string(),
        other => format!("{other:?}").to_lowercase(),
    }
}

/// The internal name of a computed (non-column) GROUP BY key: a stable
/// `group_{index}` placeholder. The executor emits the evaluated key under
/// it, and the response shaper reads the value back by it. The SELECT alias
/// never reaches this name; it is a display name only.
pub fn computed_group_key_name(index: usize) -> String {
    format!("group_{index}")
}

/// The key a finalized group row carries the GROUP BY key at `index` under.
///
/// A column key keeps its bare column name. A computed key uses
/// [`computed_group_key_name`], and so does a column key whose bare name
/// another relation's key shares (`GROUP BY x.name, y.name`): one row key
/// holds one of the two values.
pub fn group_key_row_name(keys: &[SqlExpr], index: usize) -> String {
    match keys.get(index) {
        Some(SqlExpr::Column { table, name })
            if !shares_bare_name(keys, table.as_deref(), name) =>
        {
            name.clone()
        }
        _ => computed_group_key_name(index),
    }
}

/// [`group_key_row_name`] of each key, in key order.
pub fn group_key_row_names(keys: &[SqlExpr]) -> Vec<String> {
    (0..keys.len())
        .map(|index| group_key_row_name(keys, index))
        .collect()
}

/// Whether a key of `keys` reads the column `name` of another relation than
/// `table`.
fn shares_bare_name(keys: &[SqlExpr], table: Option<&str>, name: &str) -> bool {
    keys.iter().any(|key| {
        matches!(key, SqlExpr::Column { table: other, name: named }
            if named == name && other.as_deref() != table)
    })
}

/// The key each GROUP BY key ends under in a final aggregate row, once its
/// SELECT alias applies.
///
/// `row_names` holds each key's row name and `aliases` is parallel to it. A
/// missing entry, a `None` entry, or an alias equal to the row name keeps
/// the row name. `aggregate_names` are the keys the aggregates end under.
///
/// SQL output names can repeat (`SELECT a AS x, b AS x ... GROUP BY a, b`),
/// and a row holds one cell per key. An alias therefore renames its key only
/// when no other cell of the row ends under that name: an aggregate, a key
/// that keeps its row name, or an earlier renamed key. A key whose alias is
/// taken keeps its row name, and the alias names its output column only, as
/// an aliased column of a plain SELECT does.
pub fn group_key_final_names(
    row_names: &[String],
    aliases: &[Option<String>],
    aggregate_names: &[&str],
) -> Vec<String> {
    use std::collections::HashSet;

    let wanted: Vec<Option<&str>> = row_names
        .iter()
        .enumerate()
        .map(|(index, row)| {
            aliases
                .get(index)
                .and_then(|alias| alias.as_deref())
                .filter(|alias| alias != row)
        })
        .collect();
    let mut renamed: Vec<bool> = wanted.iter().map(Option::is_some).collect();
    // A refused rename leaves its row name in the row, which can take an
    // alias an earlier pass granted. Refusals only grow, so this ends.
    loop {
        let mut taken: HashSet<&str> = aggregate_names.iter().copied().collect();
        taken.extend(
            row_names
                .iter()
                .zip(&renamed)
                .filter(|(_, renamed)| !**renamed)
                .map(|(row, _)| row.as_str()),
        );
        let mut changed = false;
        for (index, alias) in wanted.iter().enumerate() {
            let Some(alias) = alias else { continue };
            if !renamed[index] {
                continue;
            }
            if !taken.insert(*alias) {
                renamed[index] = false;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    row_names
        .iter()
        .zip(wanted.iter().zip(&renamed))
        .map(|(row, (alias, renamed))| match (alias, renamed) {
            (Some(alias), true) => (*alias).to_string(),
            _ => row.clone(),
        })
        .collect()
}

/// Marks the row key of an aggregate whose alias is a GROUP BY key's row
/// name.
const SHADOWED_AGGREGATE: &str = "__agg__";

/// The key an aggregate aliased `alias` carries while the group rows key each
/// GROUP BY value by its row name.
///
/// HAVING reads a key by its row name. An aggregate aliased to that name
/// therefore takes a key of its own, which ORDER BY on the alias reads.
pub fn aggregate_row_name(alias: &str, row_names: &[String]) -> String {
    if row_names.iter().any(|row| row == alias) {
        format!("{SHADOWED_AGGREGATE}{alias}")
    } else {
        alias.to_string()
    }
}

/// The SELECT alias of the aggregate a group row keys as `key`.
pub fn aggregate_select_name<'a>(key: &'a str, row_names: &[String]) -> &'a str {
    key.strip_prefix(SHADOWED_AGGREGATE)
        .filter(|alias| row_names.iter().any(|row| row == alias))
        .unwrap_or(key)
}

/// The key an aggregate aliased `alias` ends under in a final aggregate row.
///
/// `key_names` are the [`group_key_final_names`] of the same row. The
/// aggregate takes its alias back unless a GROUP BY key ends under it.
pub fn aggregate_final_name(alias: &str, row_names: &[String], key_names: &[String]) -> String {
    if key_names.iter().any(|key| key == alias) {
        aggregate_row_name(alias, row_names)
    } else {
        alias.to_string()
    }
}

#[cfg(test)]
mod final_name_tests {
    use super::{
        aggregate_final_name, aggregate_row_name, aggregate_select_name, group_key_final_names,
        group_key_row_names,
    };

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    fn aliases(aliases: &[Option<&str>]) -> Vec<Option<String>> {
        aliases.iter().map(|a| a.map(str::to_string)).collect()
    }

    #[test]
    fn an_aggregate_aliased_to_a_key_name_keeps_its_own_cell() {
        let rows = names(&["a"]);
        let held = aggregate_row_name("a", &rows);
        assert_ne!(held, "a");
        assert_eq!(aggregate_select_name(&held, &rows), "a");
        assert_eq!(aggregate_row_name("n", &rows), "n");
        // The key leaves `a`, so the aggregate takes it back.
        assert_eq!(aggregate_final_name("a", &rows, &names(&["b"])), "a");
        assert_eq!(aggregate_final_name("a", &rows, &names(&["a"])), held);
    }

    #[test]
    fn distinct_aliases_rename_their_keys() {
        assert_eq!(
            group_key_final_names(&names(&["a", "b"]), &aliases(&[Some("x"), None]), &["n"]),
            names(&["x", "b"])
        );
    }

    #[test]
    fn a_repeated_alias_renames_only_the_first_key() {
        assert_eq!(
            group_key_final_names(&names(&["a", "b"]), &aliases(&[Some("x"), Some("x")]), &[]),
            names(&["x", "b"])
        );
    }

    #[test]
    fn an_alias_an_aggregate_or_a_kept_key_holds_keeps_the_row_name() {
        assert_eq!(
            group_key_final_names(&names(&["a"]), &aliases(&[Some("n")]), &["n"]),
            names(&["a"])
        );
        assert_eq!(
            group_key_final_names(&names(&["a", "b"]), &aliases(&[Some("b"), None]), &[]),
            names(&["a", "b"])
        );
    }

    #[test]
    fn swapped_aliases_both_apply() {
        assert_eq!(
            group_key_final_names(&names(&["a", "b"]), &aliases(&[Some("b"), Some("a")]), &[]),
            names(&["b", "a"])
        );
    }

    #[test]
    fn a_refused_rename_frees_no_name_another_rename_took() {
        // `b AS n` is refused by the aggregate `n`, so `b` stays in the row
        // and `a AS b` must not take it.
        assert_eq!(
            group_key_final_names(
                &names(&["a", "b"]),
                &aliases(&[Some("b"), Some("n")]),
                &["n"]
            ),
            names(&["a", "b"])
        );
    }

    #[test]
    fn keys_of_one_name_from_two_relations_get_a_row_key_each() {
        let column = |table: Option<&str>, name: &str| crate::types::SqlExpr::Column {
            table: table.map(str::to_string),
            name: name.to_string(),
        };
        let keys = [
            column(Some("x"), "k"),
            column(Some("y"), "k"),
            column(Some("x"), "id"),
        ];
        assert_eq!(
            group_key_row_names(&keys),
            names(&["group_0", "group_1", "id"])
        );
        assert_eq!(group_key_row_names(&[column(None, "k")]), names(&["k"]));
        let repeated = [column(Some("x"), "k"), column(Some("x"), "k")];
        assert_eq!(group_key_row_names(&repeated), names(&["k", "k"]));
    }
}
