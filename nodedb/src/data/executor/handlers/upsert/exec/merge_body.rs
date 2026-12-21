// SPDX-License-Identifier: BUSL-1.1

//! The body an upsert stores over an existing row, shared by the point
//! overwrite branch and the page handler.

use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::Value;
use nodedb_types::columnar::StrictSchema;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::doc_config_key::DocConfigKey;
use crate::data::executor::handlers::transaction::redo_apply::fit_stored_rewrite;
use crate::data::executor::handlers::upsert::merge::{apply_on_conflict_updates, merge_values};

/// The merged row an upsert stores, as the MessagePack body
/// `apply_point_put` takes for both storage modes, and the fields the merge
/// wrote.
pub(in crate::data::executor) struct MergedUpsert {
    pub body: Vec<u8>,
    /// The `ON CONFLICT DO UPDATE SET` targets, else every field of the
    /// incoming body. Typeguards judge them.
    pub assigned: Vec<String>,
}

/// Decode a stored row: a strict Binary Tuple through `strict_schema`, else
/// MessagePack. A strict row stored as MessagePack decodes too.
pub(in crate::data::executor) fn decode_stored_row(
    current_bytes: &[u8],
    strict_schema: Option<&StrictSchema>,
) -> Result<Value, ErrorCode> {
    if let Some(schema) = strict_schema
        && let Some(value) =
            crate::data::executor::strict_format::binary_tuple_to_value(current_bytes, schema)
    {
        return Ok(value);
    }
    crate::data::executor::doc_format::decode_document_value(current_bytes).map_err(|_| {
        ErrorCode::Internal {
            detail: "failed to decode document for upsert".into(),
        }
    })
}

/// Merge the incoming `value` into `existing`: the `ON CONFLICT DO UPDATE
/// SET` assignments evaluated against `existing` when `assigns`, else the
/// plain field merge `UPSERT INTO` uses. `assigns` holds for a `DO UPDATE
/// SET` that names only valid-time columns, which leaves the fields alone.
pub(in crate::data::executor) fn merge_upsert_body(
    existing: Value,
    value: &[u8],
    on_conflict_updates: &[(String, UpdateValue)],
    assigns: bool,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<MergedUpsert, ErrorCode> {
    let new_val =
        crate::data::executor::doc_format::decode_document_value(value).map_err(|_| {
            ErrorCode::Internal {
                detail: "failed to decode upsert value from msgpack".into(),
            }
        })?;
    let assigned: Vec<String> = if assigns {
        crate::data::executor::handlers::write_body::assigned_names(on_conflict_updates)
    } else {
        match &new_val {
            Value::Object(fields) => fields.keys().cloned().collect(),
            _ => Vec::new(),
        }
    };
    let merged = if assigns {
        apply_on_conflict_updates(existing, &new_val, on_conflict_updates, crs)?
    } else {
        merge_values(existing, new_val)
    };
    // The merged row as a MessagePack body: `apply_point_put` encodes the
    // strict Binary Tuple, and stamps a bitemporal version, itself.
    let body = zerompk::to_msgpack_vec(&merged).map_err(|_| ErrorCode::Internal {
        detail: "failed to encode merged upsert value".into(),
    })?;
    Ok(MergedUpsert { body, assigned })
}

impl CoreLoop {
    /// Fit `merged`, an upsert's body over the stored row `stored` of
    /// `key`, to the schema its rewrite encodes under, as an update's
    /// rewrite does. The upsert's assigned fields stay. A schemaless row
    /// passes unchanged. `Err` refuses an upsert whose pin is older than the
    /// stored layout (`StalePinnedSchema`).
    pub(in crate::data::executor) fn fit_merged_upsert(
        &self,
        key: &DocConfigKey,
        stored: &[u8],
        merged: &mut MergedUpsert,
    ) -> Result<(), ErrorCode> {
        let Some(schema) = self.write_rewrite_schema(key, stored)? else {
            return Ok(());
        };
        let mut doc = crate::data::executor::doc_format::decode_document_value(&merged.body)
            .map_err(ErrorCode::from)?;
        let Value::Object(fields) = &mut doc else {
            return Ok(());
        };
        fit_stored_rewrite(schema, fields, &merged.assigned);
        merged.body = zerompk::to_msgpack_vec(&doc).map_err(|error| ErrorCode::Internal {
            detail: format!("failed to encode merged upsert value: {error}"),
        })?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "merge_body_tests.rs"]
mod tests;
