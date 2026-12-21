// SPDX-License-Identifier: BUSL-1.1

//! MATCH `ORDER BY`, `OFFSET` and `LIMIT`.
//!
//! Every core and shard returns part of the result, so the window is a
//! property of the merged rows, never of one core's.
//!
//! - **Core** ([`attach_order_keys`], [`push_down`]): each ORDER BY key is
//!   evaluated from the row's bindings before projection and carried as a
//!   hidden key ([`super::row::order_key`]), so a key the RETURN list does
//!   not project still orders. A core keeps only its own first
//!   `OFFSET + LIMIT` rows by those keys: a row past that bound on its core
//!   is past it in the merge too.
//! - **Coordinator** ([`finish_match_rows`]): the merged rows are deduplicated
//!   for DISTINCT, sorted by the typed keys, cut to `OFFSET`/`LIMIT`, and
//!   stripped of every hidden key.
//!
//! Keys compare with `value_ops::compare_sort_values`, the ORDER BY order of
//! SQL output rows. NULLs follow PostgreSQL's default
//! (`window::helpers::null_order`): last for ASC, first for DESC.

use std::cmp::Ordering;
use std::collections::HashSet;

use nodedb_query::value_ops::compare_sort_values;
use nodedb_query::window::helpers::null_order;
use nodedb_types::Value;

use super::super::ast::{MatchQuery, OrderByColumn};
use super::properties::QueryTail;
use super::row::{order_key, strip_hidden, visible_fingerprint};
use super::types::BindingRow;

/// The value of each ORDER BY key of `row`, read from its bindings. An
/// ORDER BY expr that names a RETURN column or alias reads that column's
/// expr. A dotted expr reads a node or relationship property, a bare one a
/// binding. A missing value is NULL.
pub(super) fn order_values(
    query: &MatchQuery,
    tail: &QueryTail<'_>,
    row: &BindingRow,
) -> crate::Result<Vec<Value>> {
    query
        .order_by
        .iter()
        .map(|col| {
            let expr = query
                .return_columns
                .iter()
                .find(|ret| ret.alias.as_deref() == Some(col.expr.as_str()))
                .map_or(col.expr.as_str(), |ret| ret.expr.as_str());
            let value = tail.eval_expr(row, expr)?;
            Ok(value.unwrap_or(Value::Null))
        })
        .collect()
}

/// Carry `keys` on `row` as hidden ORDER BY keys.
pub(super) fn attach_order_keys(row: &mut BindingRow, keys: Vec<Value>) {
    for (index, key) in keys.into_iter().enumerate() {
        row.insert(order_key(index), key);
    }
}

/// One core's share of the window: its rows sorted by the ORDER BY keys and
/// cut to its first `OFFSET + LIMIT`. With no LIMIT every row is kept: the
/// OFFSET applies to the merged rows.
pub(super) fn push_down(query: &MatchQuery, rows: &mut Vec<BindingRow>) {
    sort_rows(&query.order_by, rows);
    if let Some(limit) = query.limit {
        rows.truncate(limit.saturating_add(query.offset.unwrap_or(0)));
    }
}

/// The coordinator's window over the rows every core and shard returned:
/// DISTINCT over the visible columns, then ORDER BY, OFFSET and LIMIT. The
/// rows leave with no hidden key.
pub fn finish_match_rows(
    query: &MatchQuery,
    mut rows: Vec<BindingRow>,
) -> crate::Result<Vec<BindingRow>> {
    if query.distinct {
        let mut seen = HashSet::new();
        let mut kept = Vec::with_capacity(rows.len());
        for row in rows {
            if seen.insert(visible_fingerprint(&row)?) {
                kept.push(row);
            }
        }
        rows = kept;
    }
    sort_rows(&query.order_by, &mut rows);
    let offset = query.offset.unwrap_or(0).min(rows.len());
    rows.drain(..offset);
    if let Some(limit) = query.limit {
        rows.truncate(limit);
    }
    rows.iter_mut().for_each(strip_hidden);
    Ok(rows)
}

/// Stable sort of `rows` by their hidden ORDER BY keys.
fn sort_rows(order_by: &[OrderByColumn], rows: &mut [BindingRow]) {
    if order_by.is_empty() {
        return;
    }
    let keys: Vec<String> = (0..order_by.len()).map(order_key).collect();
    rows.sort_by(|a, b| {
        for (col, key) in order_by.iter().zip(&keys) {
            let (va, vb) = (
                a.get(key).unwrap_or(&Value::Null),
                b.get(key).unwrap_or(&Value::Null),
            );
            let ord = null_order(va.is_null(), vb.is_null(), col.ascending).unwrap_or_else(|| {
                let c = compare_sort_values(va, vb);
                if col.ascending { c } else { c.reverse() }
            });
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
}

#[cfg(test)]
#[path = "order_tests.rs"]
mod tests;
