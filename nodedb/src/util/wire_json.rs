// SPDX-License-Identifier: BUSL-1.1

//! Edge conversion of a typed cell to the JSON a text protocol emits.
//!
//! HTTP renders JSON text, pgwire renders a composite cell's JSON text
//! (`response_shape::cell::cell_text`), and `control::security` redacts a
//! typed cell before rendering it into a redaction preview; each converts
//! through [`value_to_wire_json`], and nowhere else: the one place a byte
//! cell picks its text form is here. This lives outside
//! `control::server::response_shape` so `control::security` — which
//! `response_shape` itself depends on for redaction — never depends back
//! on `control::server`.
//!
//! A `Value::Bytes` cell renders as unpadded standard base64, the text the
//! msgpack → JSON transcoder (`nodedb_types::msgpack_to_json_string`) emits
//! for a msgpack `bin` — not the hex `serde_json::Value::from(Value)`
//! produces. Every other variant renders exactly as that `From` does.

use base64::Engine;
use nodedb_types::Value;

/// Render one typed cell as the JSON value a text protocol emits.
pub fn value_to_wire_json(cell: &Value) -> serde_json::Value {
    match cell {
        Value::Bytes(bytes) => serde_json::Value::String(
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes),
        ),
        Value::Array(items) | Value::Set(items) => {
            serde_json::Value::Array(items.iter().map(value_to_wire_json).collect())
        }
        Value::Object(map) => serde_json::Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), value_to_wire_json(v)))
                .collect(),
        ),
        Value::Duration(d) => serde_json::Value::String(d.to_pg_interval()),
        Value::Null
        | Value::Bool(_)
        | Value::Integer(_)
        | Value::Float(_)
        | Value::String(_)
        | Value::Uuid(_)
        | Value::Ulid(_)
        | Value::DateTime(_)
        | Value::NaiveDateTime(_)
        | Value::Decimal(_)
        | Value::Geometry(_)
        | Value::Regex(_)
        | Value::Range { .. }
        | Value::Record { .. }
        | Value::ArrayCell(_)
        | Value::Vector(_) => serde_json::Value::from(cell.clone()),
        // `Value` is `#[non_exhaustive]`: a variant this crate cannot name
        // renders through the shared `From`, like the scalar arm above.
        _ => serde_json::Value::from(cell.clone()),
    }
}

#[cfg(test)]
#[path = "wire_json_tests.rs"]
mod tests;
