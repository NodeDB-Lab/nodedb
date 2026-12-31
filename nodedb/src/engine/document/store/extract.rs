// SPDX-License-Identifier: BUSL-1.1

//! JSON / MessagePack conversion and secondary-index value extraction.

/// The JSON form of a typed row, as a read of its stored bytes gives it. The
/// index codec reads that form.
pub(crate) fn stored_json(doc: &nodedb_types::Value) -> serde_json::Value {
    nodedb_types::value_to_msgpack(doc)
        .ok()
        .and_then(|bytes| nodedb_types::json_from_msgpack(&bytes).ok())
        .unwrap_or(serde_json::Value::Null)
}

/// Strip the leading `$.` or `$` prefix from a JSON path expression.
pub(crate) fn normalize_path(path: &str) -> &str {
    path.strip_prefix("$.")
        .or_else(|| path.strip_prefix('$'))
        .unwrap_or(path)
}

/// Extract scalar values at a JSON path for secondary indexing.
pub fn extract_index_values(doc: &serde_json::Value, path: &str, is_array: bool) -> Vec<String> {
    let path = normalize_path(path);
    let target = navigate_json(doc, path);

    match target {
        Some(serde_json::Value::Array(arr)) if is_array => {
            arr.iter().filter_map(json_scalar_to_string).collect()
        }
        Some(val) => json_scalar_to_string(val).into_iter().collect(),
        None => Vec::new(),
    }
}

/// Extract values from an rmpv::Value at a path.
pub(crate) fn extract_index_values_rmpv(
    value: &rmpv::Value,
    path: &str,
    is_array: bool,
) -> Vec<String> {
    let path = normalize_path(path);
    let target = navigate_rmpv(value, path);

    match target {
        Some(rmpv::Value::Array(arr)) if is_array => {
            arr.iter().filter_map(rmpv_scalar_to_string).collect()
        }
        Some(val) => rmpv_scalar_to_string(val).into_iter().collect(),
        None => Vec::new(),
    }
}

fn navigate_json<'a>(value: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    if path.is_empty() {
        return Some(value);
    }
    let mut current = value;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

fn navigate_rmpv<'a>(value: &'a rmpv::Value, path: &str) -> Option<&'a rmpv::Value> {
    if path.is_empty() {
        return Some(value);
    }
    let mut current = value;
    for segment in path.split('.') {
        let map = current.as_map()?;
        let mut found = false;
        for (k, v) in map {
            if k.as_str() == Some(segment) {
                current = v;
                found = true;
                break;
            }
        }
        if !found {
            return None;
        }
    }
    Some(current)
}

pub(crate) fn json_scalar_to_string(val: &serde_json::Value) -> Option<String> {
    crate::engine::sparse::btree_versioned::encode_json_scalar(val)
}

fn rmpv_scalar_to_string(val: &rmpv::Value) -> Option<String> {
    use crate::engine::sparse::btree_versioned::value_codec;
    match val {
        rmpv::Value::String(s) => Some(value_codec::encode_text(s.as_str()?)),
        rmpv::Value::Integer(i) => {
            if let Some(v) = i.as_i64() {
                Some(value_codec::encode_i64(v))
            } else {
                i.as_u64().map(value_codec::encode_u64)
            }
        }
        rmpv::Value::Boolean(b) => Some(value_codec::encode_bool(*b)),
        rmpv::Value::F32(f) => value_codec::encode_f64(f64::from(*f)),
        rmpv::Value::F64(f) => value_codec::encode_f64(*f),
        rmpv::Value::Binary(b) => Some(value_codec::encode_text(&base64_encode(b))),
        // A decimal files under its normalized text, so `1.5` and `1.50`
        // share one key. A probe on a decimal literal reads the same text.
        rmpv::Value::Ext(ext_type, payload) => {
            match nodedb_types::json_msgpack::scalar_from_ext(*ext_type, payload)? {
                nodedb_types::Value::Decimal(d) => value_codec::encode_decimal(&d),
                nodedb_types::Value::Uuid(u) => Some(value_codec::encode_text(&u)),
                _ => None,
            }
        }
        _ => None,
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
