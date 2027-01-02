// SPDX-License-Identifier: BUSL-1.1

//! Pure value computation for `FieldSet` (HSET-style field merge), shared by
//! the autocommit handler (`field.rs`), the predicate update, the transaction
//! resolver, in-transaction staging, and WAL replay, so a staged value and its
//! COMMIT-time durable replay are always computed by the exact same code —
//! mirrors the `nodedb_physical::kv_atomic::compute` / `stage_kv_atomic` split for
//! `Incr`/`Cas`/etc.

use nodedb_physical::physical_plan::{DeclaredColumn, UpdateValue};
use nodedb_query::msgpack_scan::{KvBodyError, KvBodyShape, kv_body_to_row, row_to_kv_body};
use nodedb_types::Value;
use nodedb_types::columnar::ColumnType;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::strict_format::{coerce_declared, coerce_declared_row};

/// Result of merging field updates into a KV document body.
#[derive(Debug)]
pub(in crate::data::executor) struct FieldSetComputation {
    /// The re-encoded (plain msgpack, not zerompk-tagged) document body.
    pub new_value: Vec<u8>,
    /// Count of updated fields that did not previously exist on the document.
    pub fields_added: u64,
}

/// Merge `updates` into the map or raw body `current` (an absent key starts
/// from an empty map) and re-encode in the body's shape.
///
/// A raw scalar body (the single-`value` SQL form, RESP `SET`) is not a
/// hash: RESP `HSET` (`allow_raw_value == false`) and any update naming a
/// field other than `"value"` is a type mismatch. SQL `UPDATE` setting only
/// `"value"` updates the scalar and keeps the raw shape.
///
/// Every `declared` column of the merged row holds the value its type
/// stores, so a value out of the declared range fails the write.
pub(in crate::data::executor) fn merge_field_updates(
    collection: &str,
    key: &[u8],
    current: Option<&[u8]>,
    updates: &[(String, UpdateValue)],
    declared: &[DeclaredColumn],
    allow_raw_value: bool,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<FieldSetComputation, ErrorCode> {
    // The merged row re-encodes in the shape it was read in, so a native row
    // keeps its typed columns, and a raw body stays raw. A fresh row is a plain map.
    let mut shape = KvBodyShape::Map;
    let mut doc = match current {
        None => std::collections::HashMap::new(),
        Some(body) => {
            let (row, read_shape) = kv_body_to_row(body)
                .map_err(|e| ErrorCode::from(crate::Error::from(KvBodyError::from(e))))?;
            shape = read_shape;
            if shape == KvBodyShape::Raw
                && (!allow_raw_value
                    || updates.is_empty()
                    || updates.iter().any(|(field, _)| field != "value"))
            {
                return Err(ErrorCode::TypeMismatch {
                    collection: collection.to_string(),
                    detail: "key holds a bare value, not a hash; field set requires typed \
                             columns"
                        .into(),
                });
            }
            let kind = row.type_name();
            let Value::Object(map) = row else {
                return Err(ErrorCode::from(crate::Error::from(
                    KvBodyError::RowNotObject { kind },
                )));
            };
            map
        }
    };

    // Snapshot pre-update state when any RHS is an expression, matching
    // PostgreSQL's simultaneous-assignment semantics.
    let snapshot = if updates
        .iter()
        .any(|(_, v)| matches!(v, UpdateValue::Expr(_)))
    {
        let mut snap = doc.clone();
        if shape == KvBodyShape::Raw
            && let Some(col) = declared.iter().find(|c| c.name == "value")
            && let Some(slot) = snap.get_mut("value")
        {
            if matches!(slot, Value::String(s) if s.is_empty())
                && !matches!(col.column_type, ColumnType::String | ColumnType::Bytes)
            {
                *slot = Value::Null;
            } else {
                *slot = coerce_declared(slot, col).map_err(ErrorCode::from)?;
            }
        }
        snap.entry("key".to_string())
            .or_insert_with(|| Value::String(String::from_utf8_lossy(key).into_owned()));
        if let Some(key_col) = declared.iter().find(|c| c.name == "key")
            && let Some(slot) = snap.get_mut("key")
        {
            *slot = coerce_declared(slot, key_col).map_err(ErrorCode::from)?;
        }
        Some(Value::Object(snap))
    } else {
        None
    };

    let mut fields_added = 0u64;
    for (field, update_val) in updates {
        let new_value = match update_val {
            UpdateValue::Literal(value_bytes) => {
                if value_bytes.is_empty() {
                    Value::Null
                } else {
                    nodedb_types::value_from_msgpack(value_bytes).map_err(|e| {
                        ErrorCode::Internal {
                            detail: format!("field set '{field}': msgpack decode: {e}"),
                        }
                    })?
                }
            }
            UpdateValue::Expr(expr) => {
                let row = snapshot.as_ref().ok_or_else(|| ErrorCode::Internal {
                    detail: format!("field set '{field}': missing expression snapshot"),
                })?;
                expr.eval(row, crs).map_err(ErrorCode::from)?
            }
        };
        if !doc.contains_key(field) {
            fields_added += 1;
        }
        doc.insert(field.clone(), new_value);
    }
    coerce_declared_row(&mut doc, declared).map_err(ErrorCode::from)?;

    let row = Value::Object(doc);
    // Upgrade a plain Map to Native when any field loses its type in plain
    // msgpack (such as UUID or Duration), matching SQL INSERT's stored shape.
    let shape = if shape == KvBodyShape::Map && !nodedb_types::plain_msgpack_keeps_type(&row) {
        KvBodyShape::Native
    } else {
        shape
    };
    let new_value =
        row_to_kv_body(&row, shape).map_err(|e| ErrorCode::from(crate::Error::from(e)))?;

    Ok(FieldSetComputation {
        new_value,
        fields_added,
    })
}

#[cfg(test)]
#[path = "field_compute_tests.rs"]
mod tests;
