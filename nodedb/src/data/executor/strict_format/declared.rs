// SPDX-License-Identifier: BUSL-1.1

//! The write rule for a declared numeric column of a schemaless document or
//! KV collection.
//!
//! A value meets [`coerce_declared_value`], the rule the strict and columnar
//! encoders apply: it is re-typed, then checked against the declared integer
//! or float width. Every write path of the two engines runs it on the row it
//! is about to store, so a literal and a computed value meet the same rule.
//! Fitting is idempotent: a value the planner already fitted fits to itself.
//!
//! A decimal is stored typed, as the decimal ext of plain msgpack, at the
//! scale its column fits it to. A JSON document holds it as its text, and
//! [`coerce_declared_body`] reads that text back as the decimal once the
//! document is encoded. `NULL` passes through: nullability is checked
//! elsewhere.

use std::collections::HashMap;

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_types::value::Value;

use super::coerce::coerce_declared_value;

/// `value` as `column` stores it.
///
/// A value out of the declared range is refused with
/// [`crate::Error::NumericValueOutOfRange`] (SQLSTATE 22003).
pub(crate) fn coerce_declared(value: &Value, column: &DeclaredColumn) -> crate::Result<Value> {
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    coerce_declared_value(
        value,
        &column.column_type,
        column.int_width,
        column.float_width,
        &column.name,
    )
}

/// Whether `stored` already holds `fitted` as the column stores it. Two
/// decimals of one value at different scales, such as `1.5` and `1.50`,
/// are stored differently: `Value` equality ignores the scale.
pub(crate) fn stores_as(stored: &Value, fitted: &Value) -> bool {
    match (stored, fitted) {
        (Value::Decimal(a), Value::Decimal(b)) => a.serialize() == b.serialize(),
        _ => stored == fitted,
    }
}

/// Re-type every declared field of a MessagePack map body.
///
/// Only the declared fields present in the body are rewritten. Every other
/// field keeps its bytes. A body that is not a map, or holds no declared
/// field, is returned unchanged.
pub(crate) fn coerce_declared_body(
    body: Vec<u8>,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    if declared.is_empty() {
        return Ok(body);
    }
    if crate::data::executor::response_codec::is_native_row(&body) {
        let mut doc = crate::data::executor::doc_format::decode_document_value(&body)?;
        if let Value::Object(fields) = &mut doc {
            coerce_declared_row(fields, declared)?;
            return zerompk::to_msgpack_vec(&doc).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("coerced native body: {e}"),
            });
        }
        return Ok(body);
    }
    let mut replaced: Vec<(&str, Vec<u8>)> = Vec::new();
    for column in declared {
        let Some((start, end)) = nodedb_query::msgpack_scan::extract_field(&body, 0, &column.name)
        else {
            continue;
        };
        let Some(field) = body.get(start..end) else {
            continue;
        };
        let value =
            nodedb_types::value_from_msgpack(field).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("column '{}': {e}", column.name),
            })?;
        let coerced = coerce_declared(&value, column)?;
        if stores_as(&value, &coerced) {
            continue;
        }
        let encoded =
            nodedb_types::value_to_msgpack(&coerced).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("column '{}': {e}", column.name),
            })?;
        replaced.push((column.name.as_str(), encoded));
    }
    if replaced.is_empty() {
        return Ok(body);
    }
    let pairs: Vec<(&str, &[u8])> = replaced
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    Ok(nodedb_query::msgpack_scan::merge_fields(&body, &pairs))
}

/// Re-type every declared field of a decoded document, in place.
pub(crate) fn coerce_declared_doc(
    doc: &mut serde_json::Value,
    declared: &[DeclaredColumn],
) -> crate::Result<()> {
    if declared.is_empty() {
        return Ok(());
    }
    let Some(object) = doc.as_object_mut() else {
        return Ok(());
    };
    for column in declared {
        let Some(slot) = object.get_mut(&column.name) else {
            continue;
        };
        let coerced = coerce_declared(&Value::from(slot.clone()), column)?;
        *slot = serde_json::Value::from(coerced);
    }
    Ok(())
}

/// Re-type every declared field of a decoded row, in place.
pub(crate) fn coerce_declared_row(
    row: &mut HashMap<String, Value>,
    declared: &[DeclaredColumn],
) -> crate::Result<()> {
    for column in declared {
        let Some(slot) = row.get_mut(&column.name) else {
            continue;
        };
        *slot = coerce_declared(slot, column)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "declared_tests.rs"]
mod tests;
