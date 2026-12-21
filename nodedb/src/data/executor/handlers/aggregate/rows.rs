// SPDX-License-Identifier: BUSL-1.1

//! Post-aggregate row helpers: user-alias renaming, HAVING, and ORDER BY
//! sorting.
//!
//! Rows are `nodedb_types::Value::Object` maps keyed by output column name.
//! `Value` holds every aggregate result as computed, NaN and ±Infinity
//! included, which a JSON number cannot.

use std::cmp::Ordering;

use nodedb_physical::physical_plan::AggregateSpec;
use nodedb_types::Value;

use crate::bridge::scan_filter::ScanFilter;

/// Rename each aggregate output column from its canonical alias to the
/// user alias, where the two differ.
///
/// Two aggregates with one canonical alias share one computed column, as
/// `count(*) AS a, count(*) AS b` does. Each user alias receives a copy of
/// it. The canonical column stays only when an aggregate keeps it as its
/// output name.
pub(in crate::data::executor::handlers) fn apply_user_aliases_to_rows(
    rows: &mut [Value],
    aggregates: &[AggregateSpec],
) {
    let renames: Vec<(&str, &str)> = aggregates
        .iter()
        .filter_map(|agg| {
            agg.user_alias
                .as_deref()
                .filter(|alias| *alias != agg.alias)
                .map(|alias| (agg.alias.as_str(), alias))
        })
        .collect();

    if renames.is_empty() {
        return;
    }
    let kept: Vec<&str> = aggregates
        .iter()
        .filter(|agg| {
            agg.user_alias
                .as_deref()
                .is_none_or(|alias| alias == agg.alias)
        })
        .map(|agg| agg.alias.as_str())
        .collect();

    for row in rows {
        if let Value::Object(obj) = row {
            let copies: Vec<(&str, Value)> = renames
                .iter()
                .filter_map(|(from, to)| obj.get(*from).map(|value| (*to, value.clone())))
                .collect();
            for (from, _) in &renames {
                if !kept.contains(from) {
                    obj.remove(*from);
                }
            }
            for (to, value) in copies {
                obj.insert(to.to_string(), value);
            }
        }
    }
}

/// Keep the rows that match every HAVING predicate. An evaluation error in
/// a predicate fails the statement.
pub(in crate::data::executor::handlers) fn retain_having(
    rows: &mut Vec<Value>,
    predicates: &[ScanFilter],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if predicates.is_empty() {
        return Ok(());
    }
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows.drain(..) {
        // A native row keeps each aggregate's type, so a Decimal sum compares
        // by value, never as its text.
        let mp = zerompk::to_msgpack_vec(&row).map_err(|e| crate::Error::Codec {
            detail: format!("HAVING row encode: {e}"),
        })?;
        if ScanFilter::all_match_binary(predicates, &mp, crs)? {
            kept.push(row);
        }
    }
    *rows = kept;
    Ok(())
}

/// Sort finalized group rows by the post-aggregate ORDER BY terms.
///
/// A key naming an output column reads straight out of the row; a computed
/// key (`ORDER BY 1000 / SUM(amount)`) is evaluated against it, with the
/// planner having already bound each aggregate call to the column it lands in.
///
/// Evaluation is fallible — a zero divisor in a sort key fails the statement
/// with SQLSTATE `22012` — so every row's keys are evaluated up front, where
/// the error can propagate, rather than inside the comparator. Keys missing
/// from a row sort as NULL, placed by the key's NULLS FIRST/LAST setting. The
/// sort is stable to preserve relative order of equal-key rows.
pub(in crate::data::executor::handlers) fn sort_aggregated_rows(
    rows: &mut [Value],
    sort_keys: &[nodedb_physical::physical_plan::SortKeySpec],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if sort_keys.is_empty() {
        return Ok(());
    }

    let keyed: Vec<Vec<Value>> = rows
        .iter()
        .map(|row| {
            sort_keys
                .iter()
                .map(|k| k.expr.eval(row, crs).map_err(crate::Error::from))
                .collect::<crate::Result<Vec<_>>>()
        })
        .collect::<crate::Result<Vec<_>>>()?;

    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by(|&a, &b| {
        for (idx, key) in sort_keys.iter().enumerate() {
            let av = keyed[a].get(idx).filter(|v| !v.is_null());
            let bv = keyed[b].get(idx).filter(|v| !v.is_null());
            let ord = match (av, bv) {
                (Some(x), Some(y)) => {
                    key.direct(nodedb_query::value_ops::compare_sort_values(x, y))
                }
                // At least one side is NULL, so `order_nulls` returns `Some`.
                _ => key
                    .order_nulls(av.is_none(), bv.is_none())
                    .unwrap_or(Ordering::Equal),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });

    let original = rows.to_vec();
    for (dst, &src) in order.iter().enumerate() {
        rows[dst] = original[src].clone();
    }
    Ok(())
}

#[cfg(test)]
#[path = "rows_tests.rs"]
mod tests;
