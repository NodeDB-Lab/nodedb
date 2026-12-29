// SPDX-License-Identifier: BUSL-1.1

//! Value coercion and JSON conversion for strict document columns.

use nodedb_types::columnar::{ColumnDef, ColumnType, FloatWidth, IntWidth, StrictSchema};
use nodedb_types::value::Value;

/// Coerce a `nodedb_types::Value` to the value `column` stores.
///
/// The value is re-typed to the column type, then checked against the
/// declared integer or float width. A value out of the declared range is
/// refused with [`crate::Error::NumericValueOutOfRange`] (SQLSTATE 22003).
pub fn coerce_value(val: &Value, column: &ColumnDef) -> crate::Result<Value> {
    coerce_declared_value(
        val,
        &column.column_type,
        column.int_width,
        column.float_width,
        &column.name,
    )
}

/// Coerce each field of `row` to its column's declared type, as the tuple
/// encoder stores it. A gate that judges a row before it encodes judges the
/// stored value: `9.996` in a `DECIMAL(10,2)` column is `10.00`.
pub(crate) fn coerce_strict_row(
    row: &mut std::collections::HashMap<String, Value>,
    schema: &StrictSchema,
) -> crate::Result<()> {
    for column in &schema.columns {
        if nodedb_types::columnar::schema::is_reserved_bitemporal_column(&column.name) {
            continue;
        }
        if let Some(value) = row.get_mut(&column.name)
            && !value.is_null()
        {
            *value = coerce_value(value, column)?;
        }
    }
    Ok(())
}

/// The declared numeric rule every write path applies: re-type `val` to
/// `col_type`, then check the declared width. Strict, columnar, schemaless
/// and KV columns all run this one rule.
pub(crate) fn coerce_declared_value(
    val: &Value,
    col_type: &ColumnType,
    int_width: Option<IntWidth>,
    float_width: Option<FloatWidth>,
    col_name: &str,
) -> crate::Result<Value> {
    let typed = coerce_to_type(val, col_type, col_name)?;
    check_declared_width(&typed, int_width, float_width, col_name)?;
    Ok(typed)
}

/// Refuse an integer outside the declared `SMALLINT` / `INTEGER` range, and
/// a finite float that overflows `REAL`. Rounding into `REAL` is accepted.
fn check_declared_width(
    value: &Value,
    int_width: Option<IntWidth>,
    float_width: Option<FloatWidth>,
    col_name: &str,
) -> crate::Result<()> {
    match value {
        Value::Integer(n) => match int_width {
            Some(width) if !width.contains(*n) => {
                Err(out_of_range(col_name, &n.to_string(), width.pg_type_name()))
            }
            _ => Ok(()),
        },
        Value::Float(f) => match float_width {
            Some(width @ FloatWidth::F32) if f.is_finite() && !(*f as f32).is_finite() => {
                Err(out_of_range(col_name, &f.to_string(), width.pg_type_name()))
            }
            _ => Ok(()),
        },
        _ => Ok(()),
    }
}

/// A value outside the range of `declared_type`: SQLSTATE `22003`.
fn out_of_range(column: &str, value: &str, declared_type: &str) -> crate::Error {
    crate::Error::NumericValueOutOfRange {
        detail: format!(
            "value {value} is out of range for column '{column}' of type {declared_type}"
        ),
    }
}

/// Text that does not parse as `declared_type`: SQLSTATE `22P02`.
fn invalid_text(column: &str, text: &str, declared_type: &str) -> crate::Error {
    crate::Error::InvalidTextRepresentation {
        detail: format!("column '{column}': cannot parse '{text}' as {declared_type}"),
    }
}

/// A value of a kind `declared_type` does not hold: SQLSTATE `42804`.
fn wrong_kind(column: &str, value: &Value, declared_type: &str) -> crate::Error {
    crate::Error::DatatypeMismatch {
        detail: format!("column '{column}': expected {declared_type}, got {value:?}"),
    }
}

/// The error for a float with no `i64` image. A finite float with a
/// fraction, such as `2.5`, is the wrong kind for an integer column. NaN, an
/// infinity, and a magnitude past `i64` are out of range.
fn float_to_int_error(column: &str, f: f64) -> crate::Error {
    if f.is_finite() && f.fract() != 0.0 {
        crate::Error::DatatypeMismatch {
            detail: format!("column '{column}': {f} is not a whole number, expected INT"),
        }
    } else {
        out_of_range(column, &f.to_string(), "INT")
    }
}

/// The error for text that does not parse as an integer of `declared_type`.
/// Digits past the `i64` range are out of range. Anything else is text the
/// type cannot read.
fn int_text_error(
    column: &str,
    text: &str,
    declared_type: &str,
    error: &std::num::ParseIntError,
) -> crate::Error {
    match error.kind() {
        std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
            out_of_range(column, text, declared_type)
        }
        _ => invalid_text(column, text, declared_type),
    }
}

/// Re-type `val` to `col_type`. No declared width is checked.
///
/// A refusal carries the SQLSTATE PostgreSQL gives the same assignment:
/// text that does not parse is `22P02`, a value past the type's range is
/// `22003`, and a value of the wrong kind is `42804`. A timestamp column
/// refuses text that is not a date-time with `22007`, and an instant past
/// its range with `22008`.
fn coerce_to_type(val: &Value, col_type: &ColumnType, col_name: &str) -> crate::Result<Value> {
    match col_type {
        ColumnType::Bool => match val {
            Value::Bool(_) => Ok(val.clone()),
            Value::Integer(n) => Ok(Value::Bool(*n != 0)),
            Value::String(s) => match s.to_lowercase().as_str() {
                "true" | "1" | "yes" => Ok(Value::Bool(true)),
                "false" | "0" | "no" => Ok(Value::Bool(false)),
                _ => Err(invalid_text(col_name, s, "BOOL")),
            },
            _ => Err(wrong_kind(col_name, val, "BOOL")),
        },
        ColumnType::Int64 => match val {
            Value::Integer(_) => Ok(val.clone()),
            // A whole float in `i64` range; any other float has no INT image.
            Value::Float(f) => float_to_i64(*f)
                .map(Value::Integer)
                .ok_or_else(|| float_to_int_error(col_name, *f)),
            // A whole decimal in `i64` range. A fractional decimal is the
            // wrong kind. A whole one past `i64`, such as a `u64` above
            // `i64::MAX`, is out of range.
            Value::Decimal(d) if !d.is_integer() => Err(crate::Error::DatatypeMismatch {
                detail: format!("column '{col_name}': {d} is not a whole number, expected INT"),
            }),
            Value::Decimal(d) => rust_decimal::prelude::ToPrimitive::to_i64(d)
                .map(Value::Integer)
                .ok_or_else(|| out_of_range(col_name, &d.to_string(), "INT")),
            Value::String(s) => s
                .parse::<i64>()
                .map(Value::Integer)
                .map_err(|e| int_text_error(col_name, s, "INT", &e)),
            _ => Err(wrong_kind(col_name, val, "INT")),
        },
        ColumnType::Float64 => match val {
            Value::Float(_) => Ok(val.clone()),
            Value::Integer(n) => Ok(Value::Float(*n as f64)),
            Value::Decimal(d) => rust_decimal::prelude::ToPrimitive::to_f64(d)
                .map(Value::Float)
                .ok_or_else(|| out_of_range(col_name, &d.to_string(), "FLOAT")),
            Value::String(s) => s
                .parse::<f64>()
                .map(Value::Float)
                .map_err(|_| invalid_text(col_name, s, "FLOAT")),
            _ => Err(wrong_kind(col_name, val, "FLOAT")),
        },
        ColumnType::Uuid => match val {
            Value::Uuid(s) | Value::String(s) => nodedb_types::id_gen::canonical_uuid(s.trim())
                .map(Value::Uuid)
                .ok_or_else(|| invalid_text(col_name, s, "UUID")),
            other => Err(wrong_kind(col_name, other, "UUID")),
        },
        ColumnType::String | ColumnType::Ulid | ColumnType::Regex => match val {
            Value::String(_) | Value::Uuid(_) | Value::Ulid(_) | Value::Regex(_) => Ok(val.clone()),
            Value::Integer(n) => Ok(Value::String(n.to_string())),
            Value::Float(f) => Ok(Value::String(f.to_string())),
            Value::Decimal(d) => Ok(Value::String(d.to_string())),
            Value::Bool(b) => Ok(Value::String(b.to_string())),
            Value::DateTime(dt) | Value::NaiveDateTime(dt) => Ok(Value::String(dt.to_iso8601())),
            Value::Duration(d) => Ok(Value::String(d.to_pg_interval())),
            Value::Geometry(g) => Ok(Value::String(g.to_string())),
            // A text column takes any value as its PostgreSQL text.
            Value::Array(items) if *col_type == ColumnType::String => Ok(Value::String(
                nodedb_types::pg_array_text::format_pg_array(items),
            )),
            Value::Bytes(bytes) if *col_type == ColumnType::String => Ok(Value::String(
                nodedb_types::bytea_text::format_bytea_hex(bytes),
            )),
            Value::Object(_) if *col_type == ColumnType::String => Ok(Value::String(
                serde_json::Value::from(val.clone()).to_string(),
            )),
            other => Err(wrong_kind(col_name, other, "STRING")),
        },
        ColumnType::Bytes => match val {
            Value::Bytes(_) => Ok(val.clone()),
            Value::String(s) if s.starts_with("\\x") || s.starts_with("\\X") => {
                nodedb_types::bytea_text::parse_bytea_text(s)
                    .map(Value::Bytes)
                    .ok_or_else(|| invalid_text(col_name, s, "BYTEA"))
            }
            Value::String(s) => {
                let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, s)
                    .or_else(|_| {
                        base64::Engine::decode(&base64::engine::general_purpose::STANDARD_NO_PAD, s)
                    })
                    .unwrap_or_else(|_| s.as_bytes().to_vec());
                Ok(Value::Bytes(bytes))
            }
            _ => Err(wrong_kind(col_name, val, "BYTES")),
        },
        ColumnType::Timestamp => {
            coerce_instant(val, col_name, "TIMESTAMP").map(Value::NaiveDateTime)
        }
        ColumnType::Timestamptz => {
            coerce_instant(val, col_name, "TIMESTAMPTZ").map(Value::DateTime)
        }
        ColumnType::SystemTimestamp => {
            // Engine-assigned; user-supplied values must not reach coercion.
            let _ = val;
            Err(crate::Error::BadRequest {
                detail: format!(
                    "column '{col_name}': SYSTEM_TIMESTAMP is engine-assigned, not user-supplied"
                ),
            })
        }
        ColumnType::Decimal(typmod) => {
            let d = match val {
                Value::Decimal(d) => *d,
                Value::Float(f) => rust_decimal::Decimal::try_from(*f)
                    .map_err(|_| out_of_range(col_name, &f.to_string(), "DECIMAL"))?,
                Value::Integer(n) => rust_decimal::Decimal::from(*n),
                Value::String(s) => {
                    s.parse::<rust_decimal::Decimal>()
                        .map_err(|error| match error {
                            rust_decimal::Error::ExceedsMaximumPossibleValue
                            | rust_decimal::Error::LessThanMinimumPossibleValue => {
                                out_of_range(col_name, s, "DECIMAL")
                            }
                            _ => invalid_text(col_name, s, "DECIMAL"),
                        })?
                }
                _ => return Err(wrong_kind(col_name, val, "DECIMAL")),
            };
            match typmod {
                Some(typmod) => typmod.fit(d).map(Value::Decimal).map_err(|error| {
                    crate::Error::NumericValueOutOfRange {
                        detail: format!("column '{col_name}': {error}"),
                    }
                }),
                None => Ok(Value::Decimal(d)),
            }
        }
        ColumnType::Vector(dim) => match val {
            Value::Bytes(b) if b.len() == *dim as usize * 4 => Ok(val.clone()),
            Value::Array(arr) => {
                let floats = extract_vector_floats(arr, col_name, *dim)?;
                validate_and_encode_vector(col_name, *dim, &floats)
            }
            Value::String(s) => {
                // UPDATE path may serialize ARRAY literal as string — parse it.
                match crate::data::executor::vector_string::parse_vector_string(s) {
                    Some(floats) => validate_and_encode_vector(col_name, *dim, &floats),
                    None => Err(invalid_text(col_name, s, &format!("VECTOR({dim})"))),
                }
            }
            _ => Err(wrong_kind(col_name, val, &format!("VECTOR({dim})"))),
        },
        ColumnType::SparseVector => match val {
            Value::String(s) => {
                nodedb_types::SparseVector::parse_literal(s)
                    .map_err(|_| invalid_text(col_name, s, "SPARSEVECTOR"))?;
                Ok(val.clone())
            }
            Value::Bytes(_) => Ok(val.clone()),
            _ => Err(wrong_kind(col_name, val, "SPARSEVECTOR")),
        },
        // The tuple encoder stores EWKB from a native geometry, its text
        // (GeoJSON, EWKT, WKT, hex EWKB) or WKB bytes.
        ColumnType::Geometry => match val {
            Value::Geometry(_) | Value::String(_) | Value::Bytes(_) => Ok(val.clone()),
            _ => Err(wrong_kind(col_name, val, "GEOMETRY")),
        },
        ColumnType::Duration => match val {
            Value::Duration(_) => Ok(val.clone()),
            Value::Integer(n) => Ok(Value::Integer(*n)),
            Value::String(s) => {
                if let Ok(n) = s.parse::<i64>() {
                    Ok(Value::Integer(n))
                } else if let Some(d) = nodedb_types::NdbDuration::parse(s) {
                    Ok(Value::Duration(d))
                } else {
                    Err(invalid_text(col_name, s, "DURATION"))
                }
            }
            _ => Err(wrong_kind(col_name, val, "DURATION")),
        },
        ColumnType::Json
        | ColumnType::Array
        | ColumnType::Set
        | ColumnType::Range
        | ColumnType::Record => {
            // Variable-length inline MessagePack column: val is raw bytes — deserialize to Value.
            if let Value::Bytes(b) = val {
                nodedb_types::value_from_msgpack(b).map_err(|e| {
                    crate::Error::InvalidTextRepresentation {
                        detail: format!(
                            "column '{col_name}': {} bytes are not a MessagePack value of \
                             type {col_type}: {e}",
                            b.len()
                        ),
                    }
                })
            } else {
                Ok(val.clone())
            }
        }
        // ColumnType is #[non_exhaustive]; unknown future types pass the value
        // through unmodified — the schema validator will catch type mismatches.
        _ => Ok(val.clone()),
    }
}

/// `f` as an `i64` when it is a whole number in `i64` range. NaN and the
/// infinities have no `i64` image.
pub(crate) fn float_to_i64(f: f64) -> Option<i64> {
    // `i64::MAX as f64` rounds up to 2^63, which is out of range.
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    (f.fract() == 0.0 && (-TWO_POW_63..TWO_POW_63).contains(&f)).then_some(f as i64)
}

/// The instant a `TIMESTAMP` or `TIMESTAMPTZ` column of type name `kind`
/// stores for `val`. An integer or a float is epoch milliseconds.
fn coerce_instant(
    val: &Value,
    col_name: &str,
    kind: &str,
) -> crate::Result<nodedb_types::NdbDateTime> {
    match val {
        Value::NaiveDateTime(dt) | Value::DateTime(dt) => Ok(*dt),
        Value::Integer(ms) => nodedb_types::NdbDateTime::from_millis(*ms)
            .map_err(|_| instant_overflow(col_name, &ms.to_string(), kind)),
        Value::Float(f) => float_millis_instant(*f, col_name, kind),
        Value::String(s) => parse_instant(s, col_name, kind),
        _ => Err(wrong_kind(col_name, val, kind)),
    }
}

/// Microseconds per millisecond.
const MICROS_PER_MILLI: f64 = 1_000.0;

/// A float count of epoch milliseconds as an instant. An instant holds epoch
/// microseconds, so a fractional millisecond is kept to the microsecond. A
/// part below one microsecond rounds half to even, as PostgreSQL's
/// `to_timestamp(double precision)` does. NaN, an infinity, and a value past
/// the microsecond range overflow the instant.
fn float_millis_instant(
    ms: f64,
    col_name: &str,
    kind: &str,
) -> crate::Result<nodedb_types::NdbDateTime> {
    float_to_i64((ms * MICROS_PER_MILLI).round_ties_even())
        .map(nodedb_types::NdbDateTime::from_micros)
        .ok_or_else(|| instant_overflow(col_name, &ms.to_string(), kind))
}

/// A time text as an instant: an integer count of epoch milliseconds, or a
/// date-time spelling. A count past the instant range overflows the
/// instant. Any other text is not a date-time.
fn parse_instant(s: &str, col_name: &str, kind: &str) -> crate::Result<nodedb_types::NdbDateTime> {
    if let Ok(ms) = s.parse::<i64>() {
        return nodedb_types::NdbDateTime::from_millis(ms)
            .map_err(|_| instant_overflow(col_name, s, kind));
    }
    nodedb_types::datetime::NdbDateTime::parse(s).ok_or_else(|| {
        crate::Error::InvalidDatetimeFormat {
            detail: format!("column '{col_name}': cannot parse '{s}' as {kind}"),
        }
    })
}

/// An instant outside the range `kind` holds: SQLSTATE `22008`.
fn instant_overflow(column: &str, value: &str, kind: &str) -> crate::Error {
    crate::Error::DatetimeFieldOverflow {
        detail: format!("value {value} is out of range for column '{column}' of type {kind}"),
    }
}

/// The `f32` elements of a `Value::Array` bound for a `VECTOR(dim)` column.
/// An integer, float, or decimal element is a number, as the planner's
/// vector coercion reads it. A decimal past the `f64` range is out of range.
/// An element that is not a number is the wrong kind.
fn extract_vector_floats(arr: &[Value], col_name: &str, dim: u32) -> crate::Result<Vec<f32>> {
    arr.iter()
        .map(|v| match v {
            Value::Float(f) => Ok(*f as f32),
            Value::Integer(n) => Ok(*n as f32),
            Value::Decimal(d) => rust_decimal::prelude::ToPrimitive::to_f64(d)
                .map(|f| f as f32)
                .ok_or_else(|| out_of_range(col_name, &d.to_string(), &format!("VECTOR({dim})"))),
            other => Err(wrong_kind(
                col_name,
                other,
                &format!("a number for VECTOR({dim})"),
            )),
        })
        .collect()
}

/// Check the dimension count and encode as little-endian bytes. A wrong
/// count is SQLSTATE `22000` (data_exception), as pgvector gives it.
fn validate_and_encode_vector(col_name: &str, dim: u32, floats: &[f32]) -> crate::Result<Value> {
    if floats.len() != dim as usize {
        return Err(crate::Error::DataException {
            detail: format!(
                "column '{col_name}': expected VECTOR({dim}), got {} elements",
                floats.len()
            ),
        });
    }
    let bytes: Vec<u8> = floats.iter().flat_map(|f| f.to_le_bytes()).collect();
    Ok(Value::Bytes(bytes))
}

/// Convert a typed `Value` to JSON (for pgwire output only). A set renders
/// as the JSON array of its members, as the wire rendering gives it.
pub fn value_to_json(val: &Value) -> serde_json::Value {
    match val {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Integer(i) => serde_json::json!(*i),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::String(s) | Value::Uuid(s) | Value::Ulid(s) => serde_json::Value::String(s.clone()),
        Value::Bytes(b) => serde_json::Value::String(base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD_NO_PAD,
            b,
        )),
        Value::DateTime(dt) | Value::NaiveDateTime(dt) => {
            serde_json::Value::String(dt.to_iso8601())
        }
        Value::Duration(d) => serde_json::Value::String(d.to_string()),
        Value::Decimal(d) => serde_json::Value::String(d.to_string()),
        Value::Array(arr) | Value::Set(arr) => {
            serde_json::Value::Array(arr.iter().map(value_to_json).collect())
        }
        Value::Object(map) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in map {
                obj.insert(k.clone(), value_to_json(v));
            }
            serde_json::Value::Object(obj)
        }
        // GeoJSON, `crs` member included for a non-WGS 84 SRID.
        Value::Geometry(g) => nodedb_types::geometry::geojson_tree(g),
        Value::Regex(_) | Value::Range { .. } | Value::Record { .. } | Value::ArrayCell(_) => {
            serde_json::Value::Null
        }
        // Value is #[non_exhaustive]; future variants collapse to JSON null
        // at the pgwire output boundary.
        _ => serde_json::Value::Null,
    }
}

#[cfg(test)]
#[path = "coerce_tests.rs"]
mod tests;
