// SPDX-License-Identifier: BUSL-1.1

//! The primary-key bytes of a decoded columnar sync row.
//!
//! The columnar insert handler binds each row's surrogate by these bytes, so
//! they match the bytes the SQL insert path binds the same row by.

use nodedb_types::value::Value;

/// Extract the primary-key bytes for a decoded columnar row, mirroring the
/// non-sync planner's key precedence (`id`, `document_id`, `key`). Returns an
/// empty `Vec` for headless rows (no PK column found, or PK is null/empty),
/// which the caller binds to a fresh anonymous surrogate.
///
/// String rendering matches `sql_value_to_string` in the non-sync path so
/// that a numeric id such as `Value::Integer(5)` produces `b"5"`, not
/// `b"Int(5)"`, giving identical surrogate assignments across both paths.
pub(super) fn columnar_row_pk_bytes(row: &Value) -> Vec<u8> {
    let map = match row {
        Value::Object(m) => m,
        _ => return Vec::new(),
    };
    ["id", "document_id", "key"]
        .iter()
        .find_map(|k| map.get(*k))
        .map(pk_part_string)
        .unwrap_or_default()
        .into_bytes()
}

/// The primary-key bytes of a decoded row of a collection with a composite
/// key: the identity string the SQL insert path content-addresses the row
/// by. Empty when the row leaves a key column NULL or omitted, which binds a
/// fresh anonymous surrogate.
pub(super) fn composite_row_pk_bytes(row: &Value, key_columns: &[String]) -> Vec<u8> {
    let Value::Object(map) = row else {
        return Vec::new();
    };
    crate::control::planner::sql_plan_convert::dml::composite_identity_of(key_columns, |column| {
        map.get(column).and_then(nodedb_types::value_to_pk_string)
    })
    .unwrap_or_default()
    .into_bytes()
}

/// One key value rendered as `sql_value_to_string` renders it. A value
/// with no key form renders empty, which binds an anonymous surrogate.
fn pk_part_string(value: &Value) -> String {
    nodedb_types::value_to_pk_string(value).unwrap_or_default()
}
