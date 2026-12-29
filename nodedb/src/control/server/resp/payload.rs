// SPDX-License-Identifier: BUSL-1.1

//! Data-Plane response payload decoding for the RESP surface.
//!
//! Data-Plane responses are MessagePack (`response_codec`), not JSON. Decoding
//! them with a JSON parser fails on every non-empty payload, and a decoder that
//! swallows that failure reports "no keys" / "zero" instead of the real answer.
//! Every RESP handler that needs to look inside a payload goes through here.

use crate::control::security::redaction::RedactionStore;
use crate::control::server::response_shape::redaction::{QueryRedaction, redact_envelope_row};
use crate::data::executor::response_codec::decode_payload_to_json;

/// Decode a Data-Plane payload into a JSON value.
///
/// Returns `Value::Null` for an empty or undecodable payload; callers that
/// cannot treat a decode failure as an empty result should check for `Null`
/// explicitly rather than defaulting.
pub(super) fn payload_json(payload: &[u8]) -> serde_json::Value {
    if payload.is_empty() {
        return serde_json::Value::Null;
    }
    sonic_rs::from_str(&decode_payload_to_json(payload)).unwrap_or(serde_json::Value::Null)
}

/// Extract an integer field from a Data-Plane payload.
pub(super) fn payload_field_i64(payload: &[u8], field: &str) -> Option<i64> {
    payload_json(payload).get(field)?.as_i64()
}

/// Decode a KV scan payload into its entry rows.
///
/// Shared by `KEYS`, `SCAN` and `DBSIZE`, which all read the same scan result
/// shape: a msgpack array of entry maps carrying a `key` field alongside the
/// row's stored columns.
fn scan_entries(payload: &[u8]) -> Option<Vec<serde_json::Value>> {
    match payload_json(payload) {
        serde_json::Value::Array(entries) => Some(entries),
        serde_json::Value::Null if payload.is_empty() => Some(Vec::new()),
        _ => None,
    }
}

const DEFAULT_KV_KEY_COLUMN: &str = "key";

/// Count the entries in a KV scan payload without parsing row values.
///
/// For `DBSIZE`, which reports only how many rows the collection holds. An
/// empty slice encodes zero rows; non-array payloads return `None`.
pub(super) fn scan_row_count(payload: &[u8]) -> Option<usize> {
    if payload.is_empty() {
        return Some(0);
    }
    nodedb_query::msgpack_scan::array_header(payload, 0).map(|(count, _)| count)
}

/// Decode a KV scan payload into its keys, with this command's column
/// redaction applied to each entry row first.
///
/// Raw `SET` rows may carry only `key` and `value` rather than the
/// collection's declared primary-key column name (`pk_col`). Copying `key`
/// into `pk_col` before calling [`redact_envelope_row`] ensures a redaction
/// rule on `pk_col` rewrites those rows identically to shaped SQL rows.
/// An entry whose key a rule nulls out has nothing left to list and is
/// dropped.
pub(super) fn redacted_scan_keys(
    payload: &[u8],
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    pk_col: &str,
) -> Option<Vec<Vec<u8>>> {
    let entries = scan_entries(payload)?;
    Some(redact_scan_entries(entries, redaction, store, pk_col))
}

/// Decode a cursor-bearing KV scan payload (`{"cursor": "<decimal>", "entries": [...]}`)
/// or a plain scan array payload (falling back to cursor `"0"`), applying
/// column redaction to every entry before extracting keys.
pub(super) fn redacted_scan_page(
    payload: &[u8],
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    pk_col: &str,
) -> Option<(String, Vec<Vec<u8>>)> {
    match payload_json(payload) {
        serde_json::Value::Object(mut obj) => {
            let cursor = obj
                .remove("cursor")
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_else(|| "0".to_string());
            let entries = match obj.remove("entries") {
                Some(serde_json::Value::Array(entries)) => entries,
                _ => return None,
            };
            Some((
                cursor,
                redact_scan_entries(entries, redaction, store, pk_col),
            ))
        }
        serde_json::Value::Array(entries) => Some((
            "0".to_string(),
            redact_scan_entries(entries, redaction, store, pk_col),
        )),
        serde_json::Value::Null if payload.is_empty() => Some(("0".to_string(), Vec::new())),
        _ => None,
    }
}

fn redact_scan_entries(
    mut entries: Vec<serde_json::Value>,
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    pk_col: &str,
) -> Vec<Vec<u8>> {
    for entry in &mut entries {
        if pk_col != DEFAULT_KV_KEY_COLUMN
            && let serde_json::Value::Object(map) = entry
            && !map.contains_key(pk_col)
            && let Some(raw_key) = map.get(DEFAULT_KV_KEY_COLUMN).cloned()
        {
            map.insert(pk_col.to_string(), raw_key);
        }
        // KV entries are flat field maps.
        redact_envelope_row(
            redaction,
            store,
            crate::data::executor::response_codec::RowContext::Flat,
            entry,
        );
    }
    let read_literal_key = pk_col != DEFAULT_KV_KEY_COLUMN
        && redaction.is_some_and(|resolved| {
            !resolved.field_has_rule(store, pk_col)
                && resolved.field_has_rule(store, DEFAULT_KV_KEY_COLUMN)
        });
    let extract_field = if read_literal_key {
        DEFAULT_KV_KEY_COLUMN
    } else {
        pk_col
    };
    entries
        .iter()
        .filter_map(|entry| match entry.get(extract_field)? {
            serde_json::Value::String(s) => Some(s.as_bytes().to_vec()),
            serde_json::Value::Number(n) => Some(n.to_string().into_bytes()),
            serde_json::Value::Null => None,
            _ => None,
        })
        .collect()
}

#[cfg(test)]
#[path = "payload_tests.rs"]
mod tests;
