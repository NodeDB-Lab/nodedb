// SPDX-License-Identifier: BUSL-1.1

//! Shared helpers for the protocol-neutral query-function handlers.
//!
//! Fallible helpers yield a protocol-neutral [`DdlError`] (SQLSTATE +
//! message), and the single-column `result` output builds a
//! [`DdlResult::Rows`] directly.

use nodedb_types::Value;
use serde_json::{Map, Value as JsonValue};

use crate::bridge::envelope::Response;
use crate::control::local_dispatch::reject_data_plane_error;
use crate::control::server::response_shape::project::push_flat_rows;
use crate::control::server::response_shape::types::{ShapedRow, ShapedRows};
use crate::data::executor::response_codec::{RowContext, decode_row_payload_value};

use super::super::super::result::{DdlError, DdlResult};

/// Construct a protocol-neutral DDL error (SQLSTATE + message).
pub fn err(sqlstate: &str, message: &str) -> DdlError {
    DdlError::new(sqlstate, message)
}

pub fn parse_timestamp_secs(s: &str) -> Result<u64, DdlError> {
    if let Ok(n) = s.parse::<u64>() {
        return Ok(n);
    }
    if let Some(dt) = nodedb_types::NdbDateTime::parse(s) {
        return Ok((dt.micros / 1_000_000) as u64);
    }
    Err(err("22007", &format!("cannot parse '{s}' as timestamp")))
}

/// Read a typed cell as a Decimal: a Decimal exactly, an integer, a float, or
/// text that parses. Returns `None` for any other value.
pub fn value_to_decimal(v: &Value) -> Option<rust_decimal::Decimal> {
    match v {
        Value::Decimal(d) => Some(*d),
        Value::Integer(i) => Some(rust_decimal::Decimal::from(*i)),
        Value::Float(f) => rust_decimal::Decimal::try_from(*f).ok(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// The canonical key text a typed cell matches as.
///
/// Shares [`nodedb_types::value_to_pk_string`] so `VERIFY_BALANCE`,
/// `BALANCE_AS_OF`, `TEMPORAL_LOOKUP`, and index unique checks match the same
/// canonical key identity that writes and materialized-sum joins bind: equal
/// numbers (`1`, `1.0`, `1.00`, `-0.00`), canonical UUIDs, ISO-8601 instants,
/// PostgreSQL durations, and `\x` bytea hex.
pub fn value_text(v: &Value) -> Option<String> {
    nodedb_types::value_to_pk_string(v)
}

/// Canonicalize a caller-supplied text key against the declared type of
/// `column` in `coll` (or `coll`'s primary key when `column` is `None`),
/// matching [`value_text`] and [`nodedb_types::value_to_pk_string`].
///
/// Undeclared columns, text columns, and inputs that do not parse under the
/// declared type keep `raw` verbatim.
pub fn canonicalize_key_for_collection(
    coll: &crate::control::security::catalog::StoredCollection,
    column: Option<&str>,
    raw: &str,
) -> String {
    let (_, columns, pk) = crate::control::planner::catalog_adapter::convert_collection_type(coll);
    let target = column.or(pk.as_deref());
    let Some(col) =
        target.and_then(|name| columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)))
    else {
        return raw.to_string();
    };
    canonicalize_key_for_type(&col.data_type, raw)
}

fn canonicalize_key_for_type(data_type: &nodedb_sql::types::SqlDataType, raw: &str) -> String {
    use nodedb_sql::types::SqlDataType;
    let trimmed = raw.trim();
    match data_type {
        SqlDataType::Int64 | SqlDataType::Float64 | SqlDataType::Decimal(_) => {
            if trimmed.is_empty() || trimmed.contains('_') {
                return raw.to_string();
            }
            let parsed = if trimmed.contains(['e', 'E']) {
                rust_decimal::Decimal::from_scientific(trimmed).ok()
            } else {
                trimmed.parse::<rust_decimal::Decimal>().ok()
            };
            parsed
                .map(nodedb_types::canonical_decimal_key_text)
                .unwrap_or_else(|| raw.to_string())
        }
        SqlDataType::Uuid => {
            nodedb_types::id_gen::canonical_uuid(trimmed).unwrap_or_else(|| raw.to_string())
        }
        SqlDataType::Timestamp | SqlDataType::Timestamptz => {
            nodedb_types::NdbDateTime::parse(trimmed)
                .map(|dt| dt.to_iso8601())
                .unwrap_or_else(|| raw.to_string())
        }
        SqlDataType::Duration => nodedb_types::NdbDuration::parse(trimmed)
            .map(|d| d.to_string())
            .unwrap_or_else(|| raw.to_string()),
        SqlDataType::Bytes => nodedb_types::bytea_text::parse_bytea_text(trimmed)
            .map(|b| format!("\\x{}", hex::encode(b)))
            .unwrap_or_else(|| raw.to_string()),
        SqlDataType::Bool => match trimmed.to_ascii_lowercase().as_str() {
            "true" | "t" => "true".to_string(),
            "false" | "f" => "false".to_string(),
            _ => raw.to_string(),
        },
        SqlDataType::String
        | SqlDataType::Vector(_)
        | SqlDataType::Geometry
        | SqlDataType::Json
        | SqlDataType::Unknown => raw.to_string(),
    }
}

/// Build the single-row `result` output carrying `value`.
///
/// The output has one text column named `result` with one row holding
/// `value`.
pub fn single_result(value: &str) -> Vec<DdlResult> {
    let mut row = Map::new();
    row.insert("result".to_string(), JsonValue::String(value.to_string()));
    vec![DdlResult::Rows(ShapedRows::text_rows(
        vec!["result".to_string()],
        vec![row],
    ))]
}

/// The response, unless the Data Plane answered an error status.
///
/// Such a response carries no rows, so its empty payload would read as an
/// absent row or an empty collection. `NotFound` does name an absent row.
pub fn refuse_error_status(response: Response) -> crate::Result<Response> {
    reject_data_plane_error(&response)?;
    Ok(response)
}

/// Decode a `DocumentOp::Scan` payload into typed rows, with each row's
/// `{id, data}` scan envelope unwrapped so callers read stored fields
/// directly. Plain and native rows decode alike, and each field keeps its
/// type.
///
/// Reuses `response_shape::project::push_flat_rows` — the same unwrap the
/// pgwire/HTTP row shaper applies — so there is exactly one definition of
/// "unwrap a scan envelope" in the tree.
///
/// The callers read a row's identity under `id`, so a row that lacks `id`
/// gains it here. These rows feed the query functions only and never reach
/// a client as a result set. A payload that does not decode is an error.
pub fn scan_rows(payload: &[u8]) -> Result<Vec<ShapedRow>, DdlError> {
    let decoded = decode_row_payload_value(payload, RowContext::ScanEnvelope)
        .map_err(|e| DdlError::from_error_in_context("scan response does not decode", &e))?;
    let mut rows = Vec::new();
    push_flat_rows(
        decoded,
        RowContext::ScanEnvelope,
        nodedb_types::DEFAULT_IDENTITY_COLUMN,
        &mut rows,
    )
    .map_err(|e| DdlError::from_error(&e))?;
    Ok(rows)
}

/// Build a zero-row `result` output.
///
/// The output has one text column named `result` and no rows.
pub fn empty_result() -> Vec<DdlResult> {
    vec![DdlResult::Rows(ShapedRows::text_rows(
        vec!["result".to_string()],
        Vec::new(),
    ))]
}

#[cfg(test)]
#[path = "helpers_tests.rs"]
mod tests;
