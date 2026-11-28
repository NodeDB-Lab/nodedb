// SPDX-License-Identifier: BUSL-1.1

//! `ORDER BY` for timeseries results.
//!
//! Both timeseries result shapes — raw rows from the memtable / partitions and
//! encoded aggregate rows — are `rmpv::Value::Map`s keyed by the name the
//! client sees, so one comparator orders either. Sorting happens before the
//! row limit is applied: `ORDER BY … LIMIT n` must return the first `n` rows
//! of the requested order, not `n` arbitrary rows in that order.

use std::cmp::Ordering;

use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_types::json_msgpack::instant_from_ext;

use crate::data::executor::handlers::document::sort::compare::{is_decimal_key, native_decimal};
use crate::util::rmpv_value::{rmpv_to_value, value_to_rmpv};

/// Sort materialized result rows by the planner's ORDER BY terms.
///
/// A key that names a column is read from the row. A computed key
/// (`ORDER BY 100 / value`) is evaluated against the row, so the sort orders
/// by the requested value instead of dropping the key and returning the
/// engine's natural order under a sort the client asked for. Evaluation can
/// fail — a zero divisor surfaces as SQLSTATE `22012` — so every row's keys
/// are evaluated up front, where the error can propagate, rather than inside
/// the comparator.
///
/// Rows are compared on the keys in significance order. A field absent from a
/// row compares as NULL, and NULL sorts last ascending — PostgreSQL's default.
///
/// `decimal_keys` flags the keys that read a DECIMAL column. A flagged key
/// orders by the decimal's value, whether the cell is the decimal ext or
/// decimal text, as the document sort orders a `DECIMAL` key.
pub(in crate::data::executor) fn sort_rows_with(
    rows: &mut [rmpv::Value],
    sort_keys: &[SortKeySpec],
    decimal_keys: &[bool],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if sort_keys.is_empty() {
        return Ok(());
    }

    let keyed: Vec<Vec<rmpv::Value>> = rows
        .iter()
        .map(|row| eval_row_keys(row, sort_keys, crs))
        .collect::<crate::Result<Vec<_>>>()?;

    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by(|&a, &b| compare_key_rows(&keyed[a], &keyed[b], sort_keys, decimal_keys));

    let original = rows.to_vec();
    for (dst, &src) in order.iter().enumerate() {
        rows[dst] = original[src].clone();
    }
    Ok(())
}

/// Evaluate every sort key against one result row.
fn eval_row_keys(
    row: &rmpv::Value,
    sort_keys: &[SortKeySpec],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<rmpv::Value>> {
    let mut out = Vec::with_capacity(sort_keys.len());
    let mut row_value: Option<nodedb_types::Value> = None;

    for key in sort_keys {
        if let Some(field) = key.as_column() {
            out.push(field_of(row, field).cloned().unwrap_or(rmpv::Value::Nil));
            continue;
        }

        // Build the row's evaluable form once, and only when a computed key
        // needs it.
        let value = match row_value {
            Some(ref v) => v,
            None => row_value.insert(rmpv_to_value(row)),
        };
        let evaluated = key.expr.eval(value, crs).map_err(crate::Error::from)?;
        out.push(value_to_rmpv(&evaluated));
    }
    Ok(out)
}

fn compare_key_rows(
    a: &[rmpv::Value],
    b: &[rmpv::Value],
    sort_keys: &[SortKeySpec],
    decimal_keys: &[bool],
) -> Ordering {
    for (idx, key) in sort_keys.iter().enumerate() {
        let av = a.get(idx).filter(|v| !matches!(v, rmpv::Value::Nil));
        let bv = b.get(idx).filter(|v| !matches!(v, rmpv::Value::Nil));
        // NULL placement comes from the key's NULLS FIRST/LAST setting, which
        // the sort direction never flips.
        let ord = match key.order_nulls(av.is_none(), bv.is_none()) {
            Some(ord) => ord,
            None if is_decimal_key(decimal_keys, idx) => {
                key.direct(compare_decimals(av, bv).unwrap_or_else(|| compare_values(av, bv)))
            }
            None => key.direct(compare_values(av, bv)),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// The order of two decimal key cells, each its text or a number. `None`
/// when a side does not read as a decimal.
fn compare_decimals(a: Option<&rmpv::Value>, b: Option<&rmpv::Value>) -> Option<Ordering> {
    let a = native_decimal(&rmpv_to_value(a?))?;
    let b = native_decimal(&rmpv_to_value(b?))?;
    Some(a.cmp(&b))
}

/// Look up a field in an rmpv map row. `None` for a non-map row or a missing
/// field — both treated as NULL by the comparator.
fn field_of<'a>(row: &'a rmpv::Value, field: &str) -> Option<&'a rmpv::Value> {
    let rmpv::Value::Map(entries) = row else {
        return None;
    };
    entries
        .iter()
        .find(|(key, _)| match key {
            rmpv::Value::String(name) => name.as_str() == Some(field),
            _ => false,
        })
        .map(|(_, value)| value)
        .filter(|value| !matches!(value, rmpv::Value::Nil))
}

fn compare_values(a: Option<&rmpv::Value>, b: Option<&rmpv::Value>) -> Ordering {
    // NULL / absent sorts last in ascending order (PostgreSQL default).
    let (a, b) = match (a, b) {
        (Some(a), Some(b)) => (a, b),
        (None, None) => return Ordering::Equal,
        (None, Some(_)) => return Ordering::Greater,
        (Some(_), None) => return Ordering::Less,
    };
    if let (Some(x), Some(y)) = (as_number(a), as_number(b)) {
        // Exact: integers never round through f64. NaN sorts above every
        // number and equals NaN. Both sides are numbers, so an order exists.
        if let Some(order) = nodedb_query::value_ops::numeric_order(&x, &y) {
            return order;
        }
    }
    match (a, b) {
        (rmpv::Value::String(x), rmpv::Value::String(y)) => {
            x.as_str().unwrap_or("").cmp(y.as_str().unwrap_or(""))
        }
        (rmpv::Value::Boolean(x), rmpv::Value::Boolean(y)) => x.cmp(y),
        // A declared instant column, and a computed key that evaluates to an
        // instant, arrive as the instant ext; two instants order by their
        // epoch microseconds.
        (rmpv::Value::Ext(tx, px), rmpv::Value::Ext(ty, py)) => {
            match (instant_from_ext(*tx, px), instant_from_ext(*ty, py)) {
                (Some((_, x)), Some((_, y))) => x.cmp(&y),
                _ => Ordering::Equal,
            }
        }
        // Exotic shapes never appear in a timeseries result row; keep the
        // order stable rather than inventing one.
        _ => Ordering::Equal,
    }
}

/// Numeric view of a value, so an integer column and a float column compare
/// against each other the way SQL expects. An integer stays exact: a `u64`
/// above `i64::MAX` is an integral `Decimal`.
fn as_number(value: &rmpv::Value) -> Option<nodedb_types::Value> {
    match value {
        rmpv::Value::Integer(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => Some(nodedb_types::Value::Integer(i)),
            (None, Some(u)) => Some(nodedb_types::Value::from_u64(u)),
            (None, None) => None,
        },
        rmpv::Value::F32(f) => Some(nodedb_types::Value::Float(f64::from(*f))),
        rmpv::Value::F64(f) => Some(nodedb_types::Value::Float(*f)),
        rmpv::Value::Ext(ext_type, payload) => {
            match nodedb_types::json_msgpack::scalar_from_ext(*ext_type, payload)? {
                decimal @ nodedb_types::Value::Decimal(_) => Some(decimal),
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sort_rows(
        rows: &mut [rmpv::Value],
        sort_keys: &[SortKeySpec],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        sort_rows_with(rows, sort_keys, &[], crs)
    }

    fn row(pairs: &[(&str, rmpv::Value)]) -> rmpv::Value {
        rmpv::Value::Map(
            pairs
                .iter()
                .map(|(k, v)| (rmpv::Value::String((*k).into()), v.clone()))
                .collect(),
        )
    }

    fn ints(field: &str, rows: &[rmpv::Value]) -> Vec<i64> {
        rows.iter()
            .map(|r| match field_of(r, field) {
                Some(rmpv::Value::Integer(n)) => n.as_i64().unwrap_or(0),
                _ => i64::MIN,
            })
            .collect()
    }

    /// A row carries a decimal as its text. A DECIMAL key orders by value,
    /// an unflagged text key by its characters.
    #[test]
    fn a_decimal_key_orders_by_value() {
        let text = |s: &str| rmpv::Value::String(s.into());
        let rows = vec![
            row(&[("p", text("10.5"))]),
            row(&[("p", text("9.1"))]),
            row(&[("p", text("12345678901234567.89"))]),
        ];
        let crs = nodedb_crs::CrsContext::builtin_only();
        let order = |rows: &[rmpv::Value]| -> Vec<String> {
            rows.iter()
                .map(|r| match field_of(r, "p") {
                    Some(rmpv::Value::String(s)) => s.as_str().unwrap_or("").to_string(),
                    _ => String::new(),
                })
                .collect()
        };
        let mut by_value = rows.clone();
        sort_rows_with(
            &mut by_value,
            &[SortKeySpec::column("p", true)],
            &[true],
            &crs,
        )
        .expect("sort");
        assert_eq!(order(&by_value), ["9.1", "10.5", "12345678901234567.89"]);
        let mut by_text = rows;
        sort_rows(&mut by_text, &[SortKeySpec::column("p", true)], &crs).expect("sort");
        assert_eq!(order(&by_text), ["10.5", "12345678901234567.89", "9.1"]);
    }

    #[test]
    fn descending_order_reverses() {
        let mut rows = vec![
            row(&[("ts", rmpv::Value::Integer(100.into()))]),
            row(&[("ts", rmpv::Value::Integer(300.into()))]),
            row(&[("ts", rmpv::Value::Integer(200.into()))]),
        ];
        sort_rows(
            &mut rows,
            &[SortKeySpec::column("ts", false)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        assert_eq!(ints("ts", &rows), vec![300, 200, 100]);
    }

    #[test]
    fn ascending_order_sorts_up() {
        let mut rows = vec![
            row(&[("ts", rmpv::Value::Integer(300.into()))]),
            row(&[("ts", rmpv::Value::Integer(100.into()))]),
        ];
        sort_rows(
            &mut rows,
            &[SortKeySpec::column("ts", true)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        assert_eq!(ints("ts", &rows), vec![100, 300]);
    }

    #[test]
    fn secondary_key_breaks_ties() {
        let mut rows = vec![
            row(&[
                ("host", rmpv::Value::String("a".into())),
                ("ts", rmpv::Value::Integer(200.into())),
            ]),
            row(&[
                ("host", rmpv::Value::String("a".into())),
                ("ts", rmpv::Value::Integer(100.into())),
            ]),
        ];
        sort_rows(
            &mut rows,
            &[
                SortKeySpec::column("host", true),
                SortKeySpec::column("ts", true),
            ],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        assert_eq!(ints("ts", &rows), vec![100, 200]);
    }

    #[test]
    fn nulls_and_missing_fields_sort_last_ascending() {
        let mut rows = vec![
            row(&[("ts", rmpv::Value::Nil)]),
            row(&[("other", rmpv::Value::Integer(1.into()))]),
            row(&[("ts", rmpv::Value::Integer(5.into()))]),
        ];
        sort_rows(
            &mut rows,
            &[SortKeySpec::column("ts", true)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        assert_eq!(ints("ts", &rows)[0], 5);
    }

    #[test]
    fn integers_and_floats_compare_numerically() {
        let mut rows = vec![
            row(&[("v", rmpv::Value::F64(2.5))]),
            row(&[("v", rmpv::Value::Integer(2.into()))]),
            row(&[("v", rmpv::Value::F64(1.5))]),
        ];
        sort_rows(
            &mut rows,
            &[SortKeySpec::column("v", true)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        let vs: Vec<nodedb_types::Value> = rows
            .iter()
            .map(|r| as_number(field_of(r, "v").unwrap()).unwrap())
            .collect();
        assert_eq!(
            vs,
            vec![
                nodedb_types::Value::Float(1.5),
                nodedb_types::Value::Integer(2),
                nodedb_types::Value::Float(2.5)
            ]
        );
    }

    #[test]
    fn integers_past_two_pow_53_and_u64_sort_exactly() {
        let mut rows = vec![
            row(&[("v", rmpv::Value::Integer(9_007_199_254_740_993_i64.into()))]),
            row(&[("v", rmpv::Value::Integer(u64::MAX.into()))]),
            row(&[("v", rmpv::Value::Integer(9_007_199_254_740_992_i64.into()))]),
            row(&[("v", rmpv::Value::F64(9_007_199_254_740_992.0))]),
        ];
        sort_rows(
            &mut rows,
            &[SortKeySpec::column("v", false)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        let vs: Vec<rmpv::Value> = rows
            .iter()
            .map(|r| field_of(r, "v").unwrap().clone())
            .collect();
        assert_eq!(
            vs,
            vec![
                rmpv::Value::Integer(u64::MAX.into()),
                rmpv::Value::Integer(9_007_199_254_740_993_i64.into()),
                rmpv::Value::Integer(9_007_199_254_740_992_i64.into()),
                rmpv::Value::F64(9_007_199_254_740_992.0),
            ]
        );
    }

    #[test]
    fn an_unknown_column_leaves_the_order_untouched() {
        let mut rows = vec![
            row(&[("ts", rmpv::Value::Integer(2.into()))]),
            row(&[("ts", rmpv::Value::Integer(1.into()))]),
        ];
        sort_rows(
            &mut rows,
            &[SortKeySpec::column("nope", true)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        assert_eq!(ints("ts", &rows), vec![2, 1]);
    }

    #[test]
    fn no_sort_keys_is_a_no_op() {
        let mut rows = vec![
            row(&[("ts", rmpv::Value::Integer(2.into()))]),
            row(&[("ts", rmpv::Value::Integer(1.into()))]),
        ];
        sort_rows(&mut rows, &[], &nodedb_crs::CrsContext::builtin_only()).expect("sort");
        assert_eq!(ints("ts", &rows), vec![2, 1]);
    }
}
