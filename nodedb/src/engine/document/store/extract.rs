// SPDX-License-Identifier: BUSL-1.1

//! JSON / MessagePack conversion and secondary-index value extraction.

use nodedb_types::Value;

use crate::engine::sparse::btree_versioned::encode_index_value;

/// Strip the leading `$.` or `$` prefix from a JSON path expression.
pub(crate) fn normalize_path(path: &str) -> &str {
    path.strip_prefix("$.")
        .or_else(|| path.strip_prefix('$'))
        .unwrap_or(path)
}

/// The index keys of the scalars `doc` holds at a JSON path.
///
/// `doc` holds each field in its stored type. A rendering of the row loses the
/// type of a decimal, and with it the one key its equal values share.
pub fn extract_index_values(doc: &Value, path: &str, is_array: bool) -> Vec<String> {
    let mut current = doc;
    let path = normalize_path(path);
    if !path.is_empty() {
        for segment in path.split('.') {
            let Value::Object(fields) = current else {
                return Vec::new();
            };
            let Some(next) = fields.get(segment) else {
                return Vec::new();
            };
            current = next;
        }
    }
    match current {
        Value::Array(items) if is_array => items.iter().filter_map(encode_index_value).collect(),
        scalar => encode_index_value(scalar).into_iter().collect(),
    }
}

/// Convert serde_json::Value to rmpv::Value for MessagePack serialization.
pub fn json_to_msgpack(val: &serde_json::Value) -> rmpv::Value {
    match val {
        serde_json::Value::Null => rmpv::Value::Nil,
        serde_json::Value::Bool(b) => rmpv::Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                rmpv::Value::Integer(rmpv::Integer::from(i))
            } else if let Some(u) = n.as_u64() {
                rmpv::Value::Integer(rmpv::Integer::from(u))
            } else {
                rmpv::Value::F64(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => rmpv::Value::String(rmpv::Utf8String::from(s.as_str())),
        serde_json::Value::Array(arr) => {
            rmpv::Value::Array(arr.iter().map(json_to_msgpack).collect())
        }
        serde_json::Value::Object(obj) => rmpv::Value::Map(
            obj.iter()
                .map(|(k, v)| {
                    (
                        rmpv::Value::String(rmpv::Utf8String::from(k.as_str())),
                        json_to_msgpack(v),
                    )
                })
                .collect(),
        ),
    }
}

/// Convert rmpv::Value back to serde_json::Value.
pub(crate) fn rmpv_to_json(val: &rmpv::Value) -> serde_json::Value {
    match val {
        rmpv::Value::Nil => serde_json::Value::Null,
        rmpv::Value::Boolean(b) => serde_json::Value::Bool(*b),
        rmpv::Value::Integer(i) => {
            if let Some(n) = i.as_i64() {
                serde_json::json!(n)
            } else if let Some(n) = i.as_u64() {
                serde_json::json!(n)
            } else {
                serde_json::Value::Null
            }
        }
        rmpv::Value::F32(f) => serde_json::json!(*f),
        rmpv::Value::F64(f) => serde_json::json!(*f),
        rmpv::Value::String(s) => serde_json::Value::String(s.as_str().unwrap_or("").to_string()),
        rmpv::Value::Binary(b) => serde_json::Value::String(base64_encode(b)),
        rmpv::Value::Array(arr) => serde_json::Value::Array(arr.iter().map(rmpv_to_json).collect()),
        rmpv::Value::Map(entries) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in entries {
                let key = match k {
                    rmpv::Value::String(s) => s.as_str().unwrap_or("").to_string(),
                    other => format!("{other}"),
                };
                obj.insert(key, rmpv_to_json(v));
            }
            serde_json::Value::Object(obj)
        }
        // An instant, a UUID or a decimal renders as its JSON text. Any
        // other ext has no JSON form.
        rmpv::Value::Ext(ext_type, payload) => {
            let typed = match nodedb_types::json_msgpack::instant_from_ext(*ext_type, payload) {
                Some((kind, micros)) => Some(kind.from_micros(micros)),
                None => nodedb_types::json_msgpack::scalar_from_ext(*ext_type, payload),
            };
            typed.map_or(serde_json::Value::Null, serde_json::Value::from)
        }
    }
}

fn base64_encode(data: &[u8]) -> String {
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD_NO_PAD, data)
}

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
