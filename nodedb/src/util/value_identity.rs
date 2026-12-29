// SPDX-License-Identifier: BUSL-1.1

//! Canonical value identity for row deduplication.
//!
//! Set operations and `DISTINCT` decide whether two rows are one row. A value
//! reads typed, from a plain map or a native object, and its identity is the
//! shared canonical group identity
//! (`nodedb_query::msgpack_scan::group_key::encode_group_values`): `5`, `5.0`
//! and `5.00` are one value of any numeric type, and a string stays a string.
//! A nested object compares independent of its map order.

use nodedb_query::msgpack_scan::group_key::encode_group_values;
use nodedb_types::{ObjectView, Value};

/// The marker that opens an object's ordered form, so an object never
/// matches an array that happens to hold the same pairs.
const OBJECT_MARKER: &str = "\u{0}object";

/// `value` with every object rewritten as its key-ordered pairs, so its
/// identity does not depend on map order.
pub fn ordered(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut pairs: Vec<(String, Value)> = map.into_iter().collect();
            pairs.sort_by(|left, right| left.0.cmp(&right.0));
            let mut items = Vec::with_capacity(pairs.len() + 1);
            items.push(Value::String(OBJECT_MARKER.to_string()));
            for (key, value) in pairs {
                items.push(Value::Array(vec![Value::String(key), ordered(value)]));
            }
            Value::Array(items)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(ordered).collect()),
        Value::Set(items) => Value::Set(items.into_iter().map(ordered).collect()),
        other => other,
    }
}

/// The canonical identity text of `values`, in order.
pub fn canonical_text(values: &[Value]) -> crate::Result<String> {
    encode_group_values(values).map_err(|e| crate::Error::Codec {
        detail: format!("a row value has no canonical identity: {e}"),
    })
}

/// The identity of one row object, plain or native, compared by column
/// name: a sorted set of name/value pairs. Column order and encoding do not
/// change it. A working key a plan adds for its own use is left out.
pub fn named_row_identity(row: &[u8]) -> crate::Result<Vec<String>> {
    let view = ObjectView::new(row).map_err(|e| row_error(row, e))?;
    let mut parts = Vec::new();
    for entry in view.fields() {
        let (key, bytes) = entry.map_err(|e| row_error(row, e))?;
        let value = view.decode_value(bytes).map_err(|e| row_error(row, e))?;
        // A working key is no part of the row a client sees, and an omitted
        // field equals a stored NULL in SQL row identity.
        if nodedb_query::working_field::is_working_field(key) || value.is_null() {
            continue;
        }
        parts.push(canonical_text(&[
            Value::String(key.to_owned()),
            ordered(value),
        ])?);
    }
    parts.sort_unstable();
    Ok(parts)
}

/// The error for a row that does not read as a row object.
pub fn row_error(row: &[u8], detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::Codec {
        detail: format!("a {}-byte row is not a row object: {detail}", row.len()),
    }
}

#[cfg(test)]
#[path = "value_identity_tests.rs"]
mod tests;
