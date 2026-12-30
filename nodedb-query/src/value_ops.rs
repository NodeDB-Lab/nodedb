// SPDX-License-Identifier: Apache-2.0

//! Core value operations on `nodedb_types::Value`: comparison, coercion, truthiness.
//!
//! Equivalent to `json_ops.rs` but operates on the internal `Value` type directly,
//! avoiding the `serde_json::Value` intermediate. Used by expression evaluation,
//! computed projections, and aggregate expression paths.

use std::cmp::Ordering;

use nodedb_types::Value;

use crate::numeric_cmp::{
    Numeric, cmp_numeric, cmp_numeric_total, decimal_reading, parse_numeric_str,
};

/// Coerce a Value to f64.
///
/// - Integer/Float: direct conversion
/// - String: parse as f64
/// - Bool: `true` → `1.0`, `false` → `0.0` (when `coerce_bool` is true)
/// - Other types: `None`
pub fn value_to_f64(v: &Value, coerce_bool: bool) -> Option<f64> {
    match v {
        Value::Integer(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        Value::String(s) => s.parse::<f64>().ok(),
        Value::Bool(b) if coerce_bool => Some(if *b { 1.0 } else { 0.0 }),
        Value::Decimal(d) => {
            use rust_decimal::prelude::ToPrimitive;
            d.to_f64()
        }
        _ => None,
    }
}

/// Whether either side is a typed instant, so the pair compares by epoch
/// microseconds through `Value::sql_order` (an ISO string on the
/// other side is parsed).
pub fn involves_instant(a: &Value, b: &Value) -> bool {
    a.as_instant().is_some() || b.as_instant().is_some()
}

/// `v` read as a number: integers, floats, decimals, numeric strings, and
/// bools (`true` = 1). Integers, decimals, integer text and fractional
/// decimal text stay exact.
fn numeric_reading(v: &Value) -> Option<Numeric> {
    match v {
        Value::Integer(i) => Some(Numeric::Int(i128::from(*i))),
        Value::Bool(b) => Some(Numeric::Int(i128::from(*b))),
        Value::String(s) => parse_numeric_str(s),
        Value::Float(f) => Some(Numeric::Float(*f)),
        Value::Decimal(d) => Some(decimal_reading(d)),
        _ => None,
    }
}

/// Numeric order of `a` and `b` when both have a numeric reading (number,
/// decimal, numeric string, bool). `None` when a side is not numeric. The
/// order is total: NaN sorts above every number and equals NaN. It serves
/// sorting. A predicate orders through [`Value::sql_order`].
pub fn numeric_order(a: &Value, b: &Value) -> Option<Ordering> {
    let (na, nb) = (numeric_reading(a)?, numeric_reading(b)?);
    Some(cmp_numeric(na, nb))
}

/// Compare two Values with type coercion, for sorting and extremum
/// selection (ORDER BY, MIN / MAX, GREATEST / LEAST, window frames).
///
/// An instant orders against an instant or its text, and sorts as `Equal`
/// beside anything else, so a stable sort keeps such rows in input order.
/// Other numeric readings (bools included) order as numbers, two durations by
/// length, two arrays by their elements, and any other pair by display text. Numbers order by
/// [`cmp_numeric_total`]: a decimal against a float compares exactly, so the
/// order stays transitive across integer, float and decimal values. A
/// predicate uses `Value::sql_order` instead.
pub fn compare_values(a: &Value, b: &Value) -> Ordering {
    if involves_instant(a, b) {
        return a.cmp_coerced(b);
    }
    if let (Some(na), Some(nb)) = (numeric_reading(a), numeric_reading(b)) {
        return cmp_numeric_total(na, nb);
    }
    match (a, b) {
        (Value::Duration(x), Value::Duration(y)) => x.micros.cmp(&y.micros),
        (Value::Array(x), Value::Array(y)) => compare_arrays(x, y),
        _ => value_to_display_string(a).cmp(&value_to_display_string(b)),
    }
}

/// Order of two arrays: by the first pair of elements that differ, then by
/// length. A NULL element sorts above every other, as in PostgreSQL.
fn compare_arrays(a: &[Value], b: &[Value]) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(x, y)| match (x.is_null(), y.is_null()) {
            (false, false) => compare_sort_values(x, y),
            (x_null, y_null) => x_null.cmp(&y_null),
        })
        .find(|order| order.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

/// Order of two non-NULL values for an ORDER BY over output rows (window
/// ORDER BY, post-aggregate ORDER BY). Values sort by [`sort_class`] first,
/// so the order is total over a column of mixed types: numbers, instants,
/// durations, arrays, then every other value. Text orders by its bytes, so `"10"`
/// sorts before `"9"`. Booleans sort `false` first. Numbers sort by their
/// exact reading, NaN above every number. The caller places NULLs.
pub fn compare_sort_values(a: &Value, b: &Value) -> Ordering {
    sort_class(a)
        .cmp(&sort_class(b))
        .then_with(|| match (a, b) {
            (Value::String(x), Value::String(y)) => x.cmp(y),
            _ if sort_class(a) == SortClass::Text => {
                value_to_display_string(a).cmp(&value_to_display_string(b))
            }
            _ => compare_values(a, b),
        })
}

/// The values that share one order in [`compare_sort_values`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SortClass {
    Number,
    Instant,
    Duration,
    Array,
    Text,
}

fn sort_class(v: &Value) -> SortClass {
    match v {
        Value::Bool(_) | Value::Integer(_) | Value::Float(_) | Value::Decimal(_) => {
            SortClass::Number
        }
        Value::Duration(_) => SortClass::Duration,
        Value::Array(_) => SortClass::Array,
        _ if v.as_instant().is_some() => SortClass::Instant,
        _ => SortClass::Text,
    }
}

/// Order of two non-NULL values for MIN, MAX, GREATEST and LEAST. Two texts
/// order by their bytes. Any other pair takes [`compare_values`], so a
/// number orders against numeric text and an instant against its text.
pub fn compare_extremum_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => compare_values(a, b),
    }
}

/// Whether two values are peers under an ORDER BY: both NULL, or both
/// non-NULL and ordered `Equal` by [`compare_sort_values`]. NaN is a peer
/// of NaN.
pub fn sort_peers(a: &Value, b: &Value) -> bool {
    match (a.is_null(), b.is_null()) {
        (true, true) => true,
        (false, false) => compare_sort_values(a, b) == Ordering::Equal,
        _ => false,
    }
}

/// Whether two values are equal for a predicate: [`Value::sql_order`]
/// orders them `Equal`. A NULL side or an incomparable pair is not equal.
pub fn coerced_eq(a: &Value, b: &Value) -> bool {
    a.sql_order(b) == Some(Ordering::Equal)
}

/// Check if a Value is truthy (for boolean contexts).
///
/// - `true` → true, `false` → false
/// - `Null` → false
/// - Numbers: non-zero → true
/// - Strings: non-empty → true
/// - Arrays/Objects: always true
pub fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Null => false,
        Value::Integer(i) => *i != 0,
        Value::Float(f) => *f != 0.0,
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

/// Convert a Value to a display string.
///
/// - Strings: returned as-is (no quotes)
/// - Null: empty string
/// - Numbers/Bools: `.to_string()`
/// - Bytes: `\x` and lowercase hex, as `bytea` prints
/// - Objects/Arrays: JSON serialization
pub fn value_to_display_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        Value::Integer(i) => i.to_string(),
        // PostgreSQL's `float8out` text: `1e+20`, `NaN`, `-0`.
        Value::Float(f) => nodedb_types::value::float8_text(*f),
        Value::Bool(b) => b.to_string(),
        Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s) => s.clone(),
        Value::DateTime(dt) | Value::NaiveDateTime(dt) => dt.to_iso8601(),
        Value::Duration(d) => d.to_pg_interval(),
        Value::Decimal(d) => d.to_string(),
        Value::Bytes(bytes) => nodedb_types::bytea_text::format_bytea_hex(bytes),
        other => {
            // Fallback: convert to JSON string representation.
            let json = serde_json::Value::from(other.clone());
            json.to_string()
        }
    }
}

/// A float8 function result as a `Value`: a finite `f64` is a `Float`,
/// whole or not. NaN and the infinities, the results outside a function's
/// domain, are `Null`.
pub fn to_value_number(n: f64) -> Value {
    if n.is_finite() {
        Value::Float(n)
    } else {
        Value::Null
    }
}

#[cfg(test)]
#[path = "value_ops_tests.rs"]
mod tests;
