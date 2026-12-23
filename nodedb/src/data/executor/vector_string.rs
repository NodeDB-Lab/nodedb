// SPDX-License-Identifier: BUSL-1.1

//! Vector-string parsing shared by the strict UPDATE coerce path and the
//! schemaless point-put vector indexer.
//!
//! One field, two shapes: a vector arrives as `Value::Array` (native
//! msgpack) or `Value::String` — an SQL string literal serialized by the
//! planner's `SqlValue::String`. Both consumers must agree on the accepted
//! string forms and on what counts as malformed. A malformed or empty body
//! is an error, never a silent skip: an empty embedding is a missing
//! embedding, and a document that silently loses its embedding is
//! indistinguishable from one that never had it.

use nodedb_types::Value;
pub(crate) use nodedb_types::vector_text::parse_vector_string;

/// A field value that is not a usable vector: the caller's data error,
/// SQLSTATE `22000`, naming the collection and field.
fn vector_error(collection: &str, field_name: &str, detail: String) -> crate::Error {
    crate::Error::DataException {
        detail: format!("vector field '{field_name}' in '{collection}': {detail}"),
    }
}

/// Extract the float vector from a field value on a point put.
///
/// Accepts the native `Value::Array` (message-pack floats/integers/decimals,
/// or numeric strings), plus the `Value::String` form the planner's
/// `SqlValue::String` produces for an SQL string literal (`"[0.1, 0.2, ...]"`,
/// `"ARRAY[...]"`, or the sqlparser debug repr).
///
/// `Ok(None)` means the value is absent or not embedding-shaped at all (a
/// scalar, an object) — callers treat it as "no vector field". `Err` means
/// the field IS present but unparseable, empty, or non-finite — callers must
/// reject the write, not skip it silently. `collection` and `field_name`
/// name the failed site so an operator sees which document shape to fix.
///
/// `Value::Bytes` is deliberately `Ok(None)` and not an error: the strict
/// tuple decoder materializes a `Vector(dim)` column as `Value::Array`
/// (`nodedb_strict::decode::value`), and the forward put path hands this
/// function pre-coerce MessagePack, so no caller can deliver the coerced
/// little-endian byte form here.
pub(crate) fn floats_from_value(
    collection: &str,
    field_name: &str,
    value: &Value,
) -> crate::Result<Option<Vec<f32>>> {
    match value {
        Value::Array(arr) => {
            if arr.is_empty() {
                return Err(vector_error(
                    collection,
                    field_name,
                    "expected a non-empty vector, got an empty array".to_string(),
                ));
            }
            let mut floats = Vec::with_capacity(arr.len());
            for v in arr {
                let f = match v {
                    Value::Float(f) => *f as f32,
                    Value::Integer(i) => *i as f32,
                    Value::Decimal(d) => {
                        use rust_decimal::prelude::ToPrimitive;
                        d.to_f32().ok_or_else(|| {
                            vector_error(
                                collection,
                                field_name,
                                format!("expected a numeric element, got {d}"),
                            )
                        })?
                    }
                    Value::String(s) => s.parse::<f32>().map_err(|_| {
                        vector_error(
                            collection,
                            field_name,
                            format!("expected a numeric element, got String({s:?})"),
                        )
                    })?,
                    other => {
                        return Err(vector_error(
                            collection,
                            field_name,
                            format!("expected a numeric element, got {other:?}"),
                        ));
                    }
                };
                if !f.is_finite() {
                    return Err(vector_error(
                        collection,
                        field_name,
                        format!("expected a finite element, got {f}"),
                    ));
                }
                floats.push(f);
            }
            Ok(Some(floats))
        }
        Value::String(s) => {
            let s = s.trim();
            let floats = parse_vector_string(s).ok_or_else(|| {
                vector_error(
                    collection,
                    field_name,
                    format!("expected a VECTOR array literal, got String({s:?})"),
                )
            })?;
            if floats.is_empty() {
                return Err(vector_error(
                    collection,
                    field_name,
                    "expected a non-empty vector, got an empty array literal".to_string(),
                ));
            }
            Ok(Some(floats))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
#[path = "vector_string_tests.rs"]
mod tests;
