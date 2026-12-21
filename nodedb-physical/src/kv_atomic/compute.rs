// SPDX-License-Identifier: Apache-2.0

//! Pure value computation for `INCR`/`INCR_FLOAT`/`CAS`/`GETSET`.
//!
//! Every executor computes a stored value with these functions. On Origin
//! that is the autocommit `KvEngine` methods, transaction staging, the
//! resolve handlers, and WAL replay. On Lite it is the KV write path. All of
//! them store the same bytes for the same op.
//!
//! A body has one of two shapes ([`kv_body_shape`]). A typed row (a msgpack
//! map) keeps its typed column semantics. A raw body (the single-`value` SQL
//! form, RESP `SET`) is a byte string. `INCR` and `INCR_FLOAT` read it as
//! decimal text by the Redis rules and store the result as decimal text.

use std::collections::HashMap;

use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape, kv_body_to_row, row_to_kv_body};
use nodedb_types::Value;

use super::counter_fault::CounterFault;
use super::error::AtomicComputeError;
use super::float_text;
use crate::physical_plan::KvCounterShape;

/// The field of a typed row an atomic never targets by default.
const KEY_FIELD: &str = "key";

fn is_excluded_key_field(name: &str, pk_column: Option<&str>) -> bool {
    name == KEY_FIELD || pk_column.is_some_and(|pk| name == pk)
}

/// The typed columns of a typed body and the shape it is stored in: a plain
/// map or a native row.
type TypedRow = (HashMap<String, Value>, KvBodyShape);

/// Decode a typed body into its columns and shape. Returns `Ok(None)` for a
/// raw body, and `TypeMismatch` for a typed body that does not decode.
fn typed_row_shaped(bytes: &[u8]) -> Result<Option<TypedRow>, AtomicComputeError> {
    if kv_body_shape(bytes) == KvBodyShape::Raw {
        return Ok(None);
    }
    match kv_body_to_row(bytes) {
        Ok((Value::Object(map), shape)) => Ok(Some((map, shape))),
        Ok((other, _)) => Err(AtomicComputeError::TypeMismatch {
            detail: format!("stored row is {}, not an object", other.type_name()),
        }),
        Err(e) => Err(AtomicComputeError::TypeMismatch {
            detail: format!("stored row does not decode: {e}"),
        }),
    }
}

/// [`typed_row_shaped`] without the shape.
#[cfg(test)]
fn typed_row(bytes: &[u8]) -> Result<Option<HashMap<String, Value>>, AtomicComputeError> {
    typed_row_shaped(bytes).map(|row| row.map(|(map, _)| map))
}

/// Encode typed columns back into the shape they were read in, so a native
/// row keeps its typed columns. The fields are written in key order, so
/// every replica and every WAL replay stores the same bytes.
fn encode_map(
    map: HashMap<String, Value>,
    shape: KvBodyShape,
) -> Result<Vec<u8>, AtomicComputeError> {
    row_to_kv_body(&Value::Object(map), shape).map_err(|e| AtomicComputeError::Encode {
        detail: format!("typed row re-encode: {e}"),
    })
}

/// The column an atomic reads and writes in a typed row: the first column
/// in key order that `pick` accepts, never `key` or `pk_column`.
///
/// Key order is the order the row is stored in. A `HashMap` iterates in a
/// per-process random order, so choosing by iteration order lets two
/// replicas move two different columns.
fn target_field<T>(
    map: &HashMap<String, Value>,
    pk_column: Option<&str>,
    pick: impl Fn(&Value) -> Option<T>,
) -> Option<(String, T)> {
    let mut chosen: Option<(&String, T)> = None;
    for (name, value) in map {
        if is_excluded_key_field(name, pk_column) {
            continue;
        }
        if chosen.as_ref().is_some_and(|(best, _)| *best <= name) {
            continue;
        }
        if let Some(picked) = pick(value) {
            chosen = Some((name, picked));
        }
    }
    chosen.map(|(name, picked)| (name.clone(), picked))
}

/// Target a declared schema column directly in a typed row, refusing `key`
/// and `pk_column`.
fn declared_target<T>(
    map: &HashMap<String, Value>,
    column: Option<&str>,
    pk_column: Option<&str>,
    pick: impl Fn(&Value) -> Option<T>,
) -> Option<(String, T)> {
    let col = column.filter(|c| !is_excluded_key_field(c, pk_column))?;
    let value = map.get(col)?;
    pick(value).map(|picked| (col.to_string(), picked))
}

/// The i64 an `INCR` reads from a typed column.
fn column_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(i) => Some(*i),
        Value::Float(f) => integral_f64_to_i64(*f),
        _ => None,
    }
}

/// The f64 an `INCR_FLOAT` reads from a typed column. A decimal column reads
/// as its nearest `f64`, and the declared rule fits the sum back to its
/// scale.
fn column_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(f) => Some(*f),
        Value::Integer(i) => Some(*i as f64),
        Value::Decimal(d) => rust_decimal::prelude::ToPrimitive::to_f64(d),
        _ => None,
    }
}

/// The string a `CAS` or `GETSET` addresses in a typed column.
fn column_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        _ => None,
    }
}

/// A whole `f64` inside the i64 range, as an i64.
///
/// `i64::MAX as f64` rounds up to `2^63`, so the upper bound is strict against
/// `-(i64::MIN as f64)` (`2^63`, which is exact in `f64`).
fn integral_f64_to_i64(v: f64) -> Option<i64> {
    const I64_UPPER_EXCL: f64 = -(i64::MIN as f64);
    (v.fract() == 0.0 && v >= i64::MIN as f64 && v < I64_UPPER_EXCL).then_some(v as i64)
}

fn not_an_integer_column() -> AtomicComputeError {
    AtomicComputeError::TypeMismatch {
        detail: "row has no integer column".into(),
    }
}

fn not_a_numeric_column() -> AtomicComputeError {
    AtomicComputeError::TypeMismatch {
        detail: "row has no numeric column".into(),
    }
}

/// Read a raw body as a decimal i64 by the Redis rule.
fn parse_raw_i64(bytes: &[u8]) -> Result<i64, AtomicComputeError> {
    std::str::from_utf8(bytes)
        .ok()
        .filter(|text| is_canonical_integer(text))
        .and_then(|text| text.parse::<i64>().ok())
        .ok_or(AtomicComputeError::Counter(CounterFault::NotAnInteger))
}

/// The Redis integer grammar: `0`, or an optional `-` then digits with no
/// leading zero. A `+` sign, whitespace, and an empty body are refused.
fn is_canonical_integer(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    text == "0"
        || (digits
            .bytes()
            .next()
            .is_some_and(|b| (b'1'..=b'9').contains(&b))
            && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// The raw body for an integer: its decimal text, the text
/// `scalar_to_raw_bytes` writes for the same value.
fn raw_decimal(v: i64) -> Vec<u8> {
    v.to_string().into_bytes()
}

/// The row an absent key becomes under a typed [`KvCounterShape`]: the
/// template with `column` set to `value`.
fn fresh_typed_row(
    column: &Option<String>,
    template: &[u8],
    value: Value,
    missing_column: AtomicComputeError,
    pk_column: Option<&str>,
) -> Result<Vec<u8>, AtomicComputeError> {
    let column = column
        .as_ref()
        .filter(|c| !is_excluded_key_field(c, pk_column))
        .ok_or(missing_column)?;
    let (mut map, shape) = typed_row_shaped(template)?.ok_or(AtomicComputeError::TypeMismatch {
        detail: "fresh row template is not a typed row".into(),
    })?;
    map.insert(column.clone(), value);
    encode_map(map, shape)
}

/// Compute the new value for `INCR`, given the current body (if any).
/// Returns `(new_i64, new_bytes)`.
///
/// A typed row keeps its shape: [`KvCounterShape::Typed`] targets its declared
/// column while [`KvCounterShape::Raw`] picks the first integer column via
/// [`target_field`]. A raw body is decimal text in and decimal text out. An
/// absent key starts at 0 and takes `shape`.
pub fn incr(
    current: Option<&[u8]>,
    delta: i64,
    shape: &KvCounterShape,
) -> Result<(i64, Vec<u8>), AtomicComputeError> {
    incr_with_pk(current, delta, shape, None)
}

/// Compute the new value for `INCR`, excluding `pk_column` (and `"key"`) when
/// targeting a typed row column.
pub fn incr_with_pk(
    current: Option<&[u8]>,
    delta: i64,
    shape: &KvCounterShape,
    pk_column: Option<&str>,
) -> Result<(i64, Vec<u8>), AtomicComputeError> {
    let overflow = AtomicComputeError::Counter(CounterFault::IntegerOverflow);
    let Some(bytes) = current else {
        let written = match shape {
            KvCounterShape::Raw => raw_decimal(delta),
            KvCounterShape::Typed { column, template } => fresh_typed_row(
                column,
                template,
                Value::Integer(delta),
                not_an_integer_column(),
                pk_column,
            )?,
        };
        return Ok((delta, written));
    };
    if let Some((mut map, body_shape)) = typed_row_shaped(bytes)? {
        let (field, old_i64) = match shape {
            KvCounterShape::Raw => target_field(&map, pk_column, column_i64),
            KvCounterShape::Typed { column, .. } => {
                declared_target(&map, column.as_deref(), pk_column, column_i64)
            }
        }
        .ok_or_else(not_an_integer_column)?;
        let new_i64 = old_i64.checked_add(delta).ok_or(overflow)?;
        map.insert(field, Value::Integer(new_i64));
        return Ok((new_i64, encode_map(map, body_shape)?));
    }
    let new_i64 = parse_raw_i64(bytes)?.checked_add(delta).ok_or(overflow)?;
    Ok((new_i64, raw_decimal(new_i64)))
}

/// Compute the new value for `INCR_FLOAT`. `delta` is the client's decimal
/// text. Returns `(new_f64, new_bytes)`.
///
/// A typed row keeps its shape, targeting `shape.column` for
/// [`KvCounterShape::Typed`] or the first numeric column for
/// [`KvCounterShape::Raw`], adding in `f64`. A raw body is decimal text in and
/// decimal text out, added exactly by the Redis rules (see `float_text`). An
/// absent key starts at 0 and takes `shape`.
pub fn incr_float(
    current: Option<&[u8]>,
    delta: &str,
    shape: &KvCounterShape,
) -> Result<(f64, Vec<u8>), AtomicComputeError> {
    incr_float_with_pk(current, delta, shape, None)
}

/// Compute the new value for `INCR_FLOAT`, excluding `pk_column` (and `"key"`)
/// when targeting a typed row column.
pub fn incr_float_with_pk(
    current: Option<&[u8]>,
    delta: &str,
    shape: &KvCounterShape,
    pk_column: Option<&str>,
) -> Result<(f64, Vec<u8>), AtomicComputeError> {
    let Some(bytes) = current else {
        return match shape {
            KvCounterShape::Raw => float_text::fresh(delta),
            KvCounterShape::Typed { column, template } => {
                let value = float_text::delta_to_f64(delta)?;
                let written = fresh_typed_row(
                    column,
                    template,
                    Value::Float(value),
                    not_a_numeric_column(),
                    pk_column,
                )?;
                Ok((value, written))
            }
        };
    };
    let Some((mut map, body_shape)) = typed_row_shaped(bytes)? else {
        return float_text::add(bytes, delta);
    };
    let delta = float_text::delta_to_f64(delta)?;
    let (field, old_f64) = match shape {
        KvCounterShape::Raw => target_field(&map, pk_column, column_f64),
        KvCounterShape::Typed { column, .. } => {
            declared_target(&map, column.as_deref(), pk_column, column_f64)
        }
    }
    .ok_or_else(not_a_numeric_column)?;
    let new_f64 = old_f64 + delta;
    if !new_f64.is_finite() {
        return Err(AtomicComputeError::Counter(CounterFault::NonFinite));
    }
    map.insert(field, Value::Float(new_f64));
    Ok((new_f64, encode_map(map, body_shape)?))
}

/// Write `new_value` into the string column of the typed row `row` and
/// encode it. `column` is the column [`target_field`] picked.
fn swap_string_column(
    (mut row, shape): TypedRow,
    column: String,
    new_value: &[u8],
) -> Result<Vec<u8>, AtomicComputeError> {
    row.insert(
        column,
        Value::String(String::from_utf8_lossy(new_value).into_owned()),
    );
    encode_map(row, shape)
}

/// A typed row and its string column. `None` for an absent or raw value,
/// which `CAS` and `GETSET` overwrite. [`cas`] and [`getset`] address the
/// same column.
///
/// A typed row with no string column is a `TypeMismatch`: a raw overwrite
/// drops every column of the row.
fn string_column(
    current: Option<&[u8]>,
    pk_column: Option<&str>,
) -> Result<Option<(TypedRow, String, String)>, AtomicComputeError> {
    let Some(bytes) = current else {
        return Ok(None);
    };
    let Some((row, shape)) = typed_row_shaped(bytes)? else {
        return Ok(None);
    };
    let (column, text) = target_field(&row, pk_column, column_string).ok_or_else(|| {
        AtomicComputeError::TypeMismatch {
            detail: "row has no string column".into(),
        }
    })?;
    Ok(Some(((row, shape), column, text)))
}

/// Compute the CAS outcome: whether `expected` matches the current value,
/// and the bytes to write when it does.
///
/// The current value matches when its bytes equal `expected`, or when it is
/// a typed row whose string column holds `expected`. A typed row with a
/// string column keeps its shape: only that column is swapped.
pub fn cas(
    current: Option<&[u8]>,
    expected: &[u8],
    new_value: &[u8],
) -> Result<(bool, Vec<u8>), AtomicComputeError> {
    cas_with_pk(current, expected, new_value, None)
}

/// Compute the CAS outcome, excluding `pk_column` (and `"key"`) when
/// targeting a typed row string column.
pub fn cas_with_pk(
    current: Option<&[u8]>,
    expected: &[u8],
    new_value: &[u8],
    pk_column: Option<&str>,
) -> Result<(bool, Vec<u8>), AtomicComputeError> {
    let Some(cur) = current else {
        return Ok(if expected.is_empty() {
            (true, new_value.to_vec())
        } else {
            (false, Vec::new())
        });
    };
    let typed = string_column(current, pk_column)?;
    let column_matches = typed
        .as_ref()
        .is_some_and(|(_, _, text)| *text == String::from_utf8_lossy(expected));
    if cur != expected && !column_matches {
        return Ok((false, Vec::new()));
    }
    let write_bytes = match typed {
        Some((row, column, _)) => swap_string_column(row, column, new_value)?,
        None => new_value.to_vec(),
    };
    Ok((true, write_bytes))
}

/// Compute the bytes to write for `GETSET`: the string column of a typed
/// row swapped in place, or a plain overwrite.
pub fn getset(current: Option<&[u8]>, new_value: &[u8]) -> Result<Vec<u8>, AtomicComputeError> {
    getset_with_pk(current, new_value, None)
}

/// Compute the bytes to write for `GETSET`, excluding `pk_column` (and `"key"`)
/// when targeting a typed row string column.
pub fn getset_with_pk(
    current: Option<&[u8]>,
    new_value: &[u8],
    pk_column: Option<&str>,
) -> Result<Vec<u8>, AtomicComputeError> {
    match string_column(current, pk_column)? {
        Some((row, column, _)) => swap_string_column(row, column, new_value),
        None => Ok(new_value.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static RAW: KvCounterShape = KvCounterShape::Raw;

    /// A typed shape moving `column`, with `rest` as the other stored columns.
    fn typed_shape(column: Option<&str>, rest: &[(&str, Value)]) -> KvCounterShape {
        KvCounterShape::Typed {
            column: column.map(str::to_string),
            template: row(rest),
        }
    }

    fn row(fields: &[(&str, Value)]) -> Vec<u8> {
        let map: HashMap<String, Value> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode row")
    }

    fn columns(bytes: &[u8]) -> HashMap<String, Value> {
        typed_row(bytes)
            .expect("a typed row decodes")
            .expect("a typed row stays a typed row")
    }

    #[test]
    fn incr_on_a_one_column_typed_row_keeps_the_row() {
        let current = row(&[("n", Value::Integer(5))]);
        let (new_i64, bytes) = incr(Some(&current), 3, &RAW).expect("incr");
        assert_eq!(new_i64, 8);
        assert_eq!(columns(&bytes).get("n"), Some(&Value::Integer(8)));
    }

    #[test]
    fn incr_moves_the_first_numeric_column_in_key_order() {
        let current = row(&[
            ("b", Value::Integer(100)),
            ("a", Value::Integer(1)),
            ("label", Value::String("x".into())),
        ]);
        let (new_i64, bytes) = incr(Some(&current), 1, &RAW).expect("incr");
        assert_eq!(new_i64, 2);
        let cols = columns(&bytes);
        assert_eq!(cols.get("a"), Some(&Value::Integer(2)));
        assert_eq!(cols.get("b"), Some(&Value::Integer(100)));
        assert_eq!(cols.get("label"), Some(&Value::String("x".into())));
    }

    #[test]
    fn incr_on_a_typed_row_encodes_the_same_bytes_every_time() {
        let current = row(&[
            ("a", Value::Integer(1)),
            ("b", Value::Integer(2)),
            ("c", Value::Integer(3)),
        ]);
        let (_, first) = incr(Some(&current), 1, &RAW).expect("incr");
        for _ in 0..16 {
            let (_, again) = incr(Some(&current), 1, &RAW).expect("incr");
            assert_eq!(again, first);
        }
    }

    #[test]
    fn incr_on_a_typed_row_without_a_numeric_column_is_a_type_mismatch() {
        let current = row(&[("label", Value::String("x".into()))]);
        assert!(matches!(
            incr(Some(&current), 1, &RAW),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn incr_on_a_raw_body_reads_and_writes_decimal_text() {
        let (new_i64, bytes) = incr(Some(b"5"), 1, &RAW).expect("incr");
        assert_eq!(new_i64, 6);
        assert_eq!(bytes, b"6".to_vec());

        let (new_i64, bytes) = incr(Some(b"-10"), 3, &RAW).expect("incr");
        assert_eq!(new_i64, -7);
        assert_eq!(bytes, b"-7".to_vec());

        let (fresh, bytes) = incr(None, 4, &RAW).expect("incr");
        assert_eq!(fresh, 4);
        assert_eq!(bytes, b"4".to_vec());
    }

    #[test]
    fn incr_on_non_integer_raw_text_is_not_an_integer() {
        for body in [
            b"abc".as_slice(),
            b"",
            b"1.5",
            b"+5",
            b"05",
            b"-0",
            b" 5",
            b"5 ",
            b"99999999999999999999",
        ] {
            assert!(
                matches!(
                    incr(Some(body), 1, &RAW),
                    Err(AtomicComputeError::Counter(CounterFault::NotAnInteger))
                ),
                "{:?}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn incr_past_the_i64_range_is_an_overflow() {
        let max = i64::MAX.to_string();
        assert!(matches!(
            incr(Some(max.as_bytes()), 1, &RAW),
            Err(AtomicComputeError::Counter(CounterFault::IntegerOverflow))
        ));
        let min = i64::MIN.to_string();
        assert!(matches!(
            incr(Some(min.as_bytes()), -1, &RAW),
            Err(AtomicComputeError::Counter(CounterFault::IntegerOverflow))
        ));
        let (value, bytes) = incr(Some(min.as_bytes()), 0, &RAW).expect("i64::MIN parses");
        assert_eq!(value, i64::MIN);
        assert_eq!(bytes, min.into_bytes());
    }

    #[test]
    fn incr_float_on_a_raw_body_reads_and_writes_decimal_text() {
        let (new_f64, bytes) = incr_float(Some(b"1.5"), "1", &RAW).expect("incr_float");
        assert_eq!(new_f64, 2.5);
        assert_eq!(bytes, b"2.5".to_vec());

        let (new_f64, bytes) = incr_float(Some(b"10.5"), "0.5", &RAW).expect("incr_float");
        assert_eq!(new_f64, 11.0);
        assert_eq!(bytes, b"11".to_vec());

        let (_, bytes) = incr_float(Some(b"5"), "0.25", &RAW).expect("incr_float");
        assert_eq!(bytes, b"5.25".to_vec());

        for (stored, delta, expected) in [
            ("0.1", "0.2", "0.3"),
            ("10.5", "0.1", "10.6"),
            ("5.0e3", "200", "5200"),
            ("3.0", "0", "3"),
            ("-1.5", "1.5", "0"),
            ("1", "0.12345678901234567891", "1.12345678901234567891"),
        ] {
            let (_, bytes) = incr_float(Some(stored.as_bytes()), delta, &RAW).expect("incr_float");
            assert_eq!(bytes, expected.as_bytes().to_vec(), "{stored} + {delta}");
        }
    }

    #[test]
    fn incr_float_on_non_numeric_raw_text_is_not_a_float() {
        for body in [b"abc".as_slice(), b"", b"NaN", b" 1.5"] {
            assert!(
                matches!(
                    incr_float(Some(body), "1", &RAW),
                    Err(AtomicComputeError::Counter(CounterFault::NotAFloat))
                ),
                "{:?}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn incr_float_to_infinity_is_non_finite() {
        let max = f64::MAX.to_string();
        assert!(matches!(
            incr_float(Some(max.as_bytes()), &max, &RAW),
            Err(AtomicComputeError::Counter(CounterFault::NonFinite))
        ));
    }

    #[test]
    fn incr_float_on_a_one_column_typed_row_keeps_the_row() {
        let current = row(&[("score", Value::Float(1.5))]);
        let (new_f64, bytes) = incr_float(Some(&current), "1", &RAW).expect("incr_float");
        assert_eq!(new_f64, 2.5);
        assert_eq!(columns(&bytes).get("score"), Some(&Value::Float(2.5)));
    }

    #[test]
    fn incr_float_reads_a_decimal_column() {
        let current = row(&[("price", Value::Decimal("1.50".parse().expect("decimal")))]);
        let (new_f64, bytes) = incr_float(Some(&current), "0.25", &RAW).expect("incr_float");
        assert_eq!(new_f64, 1.75);
        assert_eq!(columns(&bytes).get("price"), Some(&Value::Float(1.75)));
    }

    #[test]
    fn incr_on_an_absent_key_under_a_typed_shape_creates_the_typed_row() {
        let shape = typed_shape(Some("n"), &[("status", Value::String("new".into()))]);
        let (value, bytes) = incr(None, 7, &shape).expect("incr");
        assert_eq!(value, 7);
        let cols = columns(&bytes);
        assert_eq!(cols.get("n"), Some(&Value::Integer(7)));
        assert_eq!(cols.get("status"), Some(&Value::String("new".into())));
    }

    #[test]
    fn incr_float_on_an_absent_key_under_a_typed_shape_creates_the_typed_row() {
        let shape = typed_shape(Some("score"), &[]);
        let (value, bytes) = incr_float(None, "2.5", &shape).expect("incr_float");
        assert_eq!(value, 2.5);
        assert_eq!(columns(&bytes).get("score"), Some(&Value::Float(2.5)));
    }

    #[test]
    fn an_absent_key_under_a_typed_shape_without_a_column_is_a_type_mismatch() {
        let shape = typed_shape(None, &[]);
        assert!(matches!(
            incr(None, 1, &shape),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));
        assert!(matches!(
            incr_float(None, "1", &shape),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn cas_on_a_one_column_typed_row_swaps_the_column() {
        let current = row(&[("state", Value::String("idle".into()))]);
        let (matched, bytes) = cas(Some(&current), b"idle", b"busy").expect("cas");
        assert!(matched);
        assert_eq!(
            columns(&bytes).get("state"),
            Some(&Value::String("busy".into()))
        );
        let (matched, _) = cas(Some(&current), b"busy", b"idle").expect("cas");
        assert!(!matched);
    }

    #[test]
    fn getset_on_a_one_column_typed_row_swaps_the_column() {
        let current = row(&[("token", Value::String("old".into()))]);
        let bytes = getset(Some(&current), b"new").expect("getset");
        assert_eq!(
            columns(&bytes).get("token"),
            Some(&Value::String("new".into()))
        );
        assert_eq!(getset(None, b"raw").expect("getset"), b"raw".to_vec());
    }

    #[test]
    fn incr_and_incr_float_with_typed_shape_target_declared_column_directly() {
        let current = row(&[("a", Value::Float(1.0)), ("b", Value::Integer(5))]);
        let shape_b = typed_shape(Some("b"), &[("a", Value::Float(1.0))]);
        let (new_i64, bytes) = incr(Some(&current), 3, &shape_b).expect("incr");
        assert_eq!(new_i64, 8);
        let cols = columns(&bytes);
        assert_eq!(cols.get("a"), Some(&Value::Float(1.0)));
        assert_eq!(cols.get("b"), Some(&Value::Integer(8)));

        let no_int_shape = typed_shape(None, &[("a", Value::Float(1.0))]);
        assert!(matches!(
            incr(Some(&current), 1, &no_int_shape),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));

        let row_int_then_float = row(&[("a", Value::Integer(1)), ("b", Value::Float(2.5))]);
        let float_shape_b = typed_shape(Some("b"), &[("a", Value::Integer(1))]);
        let (new_f64, bytes) =
            incr_float(Some(&row_int_then_float), "0.5", &float_shape_b).expect("incr_float");
        assert_eq!(new_f64, 3.0);
        let cols = columns(&bytes);
        assert_eq!(cols.get("a"), Some(&Value::Integer(1)));
        assert_eq!(cols.get("b"), Some(&Value::Float(3.0)));

        assert!(matches!(
            incr_float(Some(&row_int_then_float), "1.0", &no_int_shape),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn atomics_exclude_named_primary_key_column() {
        let num_row = row(&[("id", Value::Integer(1)), ("z_cnt", Value::Integer(10))]);
        let (val, bytes) = incr_with_pk(Some(&num_row), 2, &RAW, Some("id")).expect("incr_with_pk");
        assert_eq!(val, 12);
        let cols = columns(&bytes);
        assert_eq!(cols.get("id"), Some(&Value::Integer(1)));
        assert_eq!(cols.get("z_cnt"), Some(&Value::Integer(12)));

        let flt_row = row(&[("id", Value::Integer(1)), ("z_score", Value::Float(2.5))]);
        let (fval, bytes) = incr_float_with_pk(Some(&flt_row), "1.5", &RAW, Some("id"))
            .expect("incr_float_with_pk");
        assert_eq!(fval, 4.0);
        let cols = columns(&bytes);
        assert_eq!(cols.get("id"), Some(&Value::Integer(1)));
        assert_eq!(cols.get("z_score"), Some(&Value::Float(4.0)));

        let str_row = row(&[
            ("acct_id", Value::String("a1".into())),
            ("state", Value::String("idle".into())),
        ]);
        let (pk_match, _) =
            cas_with_pk(Some(&str_row), b"a1", b"hack", Some("acct_id")).expect("cas");
        assert!(!pk_match);
        let (matched, bytes) =
            cas_with_pk(Some(&str_row), b"idle", b"busy", Some("acct_id")).expect("cas");
        assert!(matched);
        let cols = columns(&bytes);
        assert_eq!(cols.get("acct_id"), Some(&Value::String("a1".into())));
        assert_eq!(cols.get("state"), Some(&Value::String("busy".into())));

        let bytes = getset_with_pk(Some(&str_row), b"done", Some("acct_id")).expect("getset");
        let cols = columns(&bytes);
        assert_eq!(cols.get("acct_id"), Some(&Value::String("a1".into())));
        assert_eq!(cols.get("state"), Some(&Value::String("done".into())));

        let pk_typed_shape = typed_shape(Some("id"), &[("z_cnt", Value::Integer(10))]);
        assert!(matches!(
            incr_with_pk(Some(&num_row), 1, &pk_typed_shape, Some("id")),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn a_typed_row_with_no_string_column_is_not_overwritten() {
        let current = row(&[("score", Value::Integer(5))]);
        for result in [
            getset(Some(&current), b"x").map(|_| ()),
            cas(Some(&current), &current, b"x").map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(AtomicComputeError::TypeMismatch { .. })
            ));
        }
    }

    #[test]
    fn incr_rejects_two_pow_63_float_column() {
        let two_pow_63 = -(i64::MIN as f64);
        assert_eq!(integral_f64_to_i64(two_pow_63), None);
        assert_eq!(integral_f64_to_i64(i64::MIN as f64), Some(i64::MIN));
        let max_f64_in_i64 = 9_223_372_036_854_774_784.0_f64;
        assert_eq!(
            integral_f64_to_i64(max_f64_in_i64),
            Some(9_223_372_036_854_774_784)
        );

        let current = row(&[("n", Value::Float(two_pow_63))]);
        assert!(matches!(
            incr(Some(&current), 0, &RAW),
            Err(AtomicComputeError::TypeMismatch { .. })
        ));
    }
}
