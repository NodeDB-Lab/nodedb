// SPDX-License-Identifier: BUSL-1.1

//! Document format conversion between JSON and MessagePack.
//!
//! Documents enter as JSON, are stored as MessagePack, and read back as
//! `serde_json::Value` regardless of storage format. Both may coexist in the
//! same redb table — format is detected from the first byte (MessagePack map
//! headers are 0x80-0x8F/0xDE/0xDF; JSON objects start with `{`).

use sonic_rs;

/// Build the typed error a document decode failure surfaces as.
fn decode_err(format: &str, detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::Serialization {
        format: format.to_string(),
        detail: detail.to_string(),
    }
}

/// True when the first byte marks a standard MessagePack map header.
fn looks_like_msgpack_map(first: u8) -> bool {
    (0x80..=0x8F).contains(&first) || first == 0xDE || first == 0xDF
}

/// True when the first byte marks a MessagePack array header: the outer
/// `[tag, payload]` of a tagged `nodedb_types::Value`.
fn looks_like_msgpack_array(first: u8) -> bool {
    (0x90..=0x9F).contains(&first) || first == 0xDC || first == 0xDD
}

/// Decode a tagged `nodedb_types::Value` body. Only an object is a document,
/// as [`canonicalize_document_for_storage`] accepts it.
fn decode_tagged_object(bytes: &[u8]) -> crate::Result<nodedb_types::Value> {
    match zerompk::from_msgpack::<nodedb_types::Value>(bytes) {
        Ok(value @ nodedb_types::Value::Object(_)) => Ok(value),
        Ok(other) => Err(decode_err(
            "msgpack",
            format!(
                "a tagged value body is a document only as an object, got {}",
                other.type_name()
            ),
        )),
        Err(e) => Err(decode_err("msgpack", e)),
    }
}

/// Convert a document byte blob to `serde_json::Value`. The first byte picks
/// the decoder:
///
/// - A MessagePack map header: a standard map, the stored form.
/// - A MessagePack array header: a tagged `nodedb_types::Value` object, an
///   input form the write path canonicalizes.
/// - Anything else: JSON, the body the native protocol's document put sends.
///
/// No header byte of the first two classes can begin JSON, so a failure there
/// is reported as a MessagePack error, never retried as JSON. A stray suffix
/// or two concatenated documents fail rather than silently decode the leading
/// value. Binary Tuple is NOT auto-detected — strict collections must use
/// `binary_tuple_to_json()`.
pub(super) fn decode_document(bytes: &[u8]) -> crate::Result<serde_json::Value> {
    if bytes.is_empty() {
        return Err(decode_err("document", "empty body"));
    }

    if looks_like_msgpack_map(bytes[0]) {
        return nodedb_types::json_from_msgpack(bytes).map_err(|e| decode_err("msgpack", e));
    }
    if looks_like_msgpack_array(bytes[0]) {
        return decode_tagged_object(bytes)
            .map(|value| crate::util::wire_json::value_to_wire_json(&value));
    }

    sonic_rs::from_slice(bytes).map_err(|e| decode_err("json", e))
}

/// Render a document body as client JSON.
///
/// A native object (`[7, {...}]`) renders through
/// `crate::util::wire_json::value_to_wire_json`, the renderer every typed
/// value takes to a client: a Decimal is a JSON string of its exact digits and
/// scale, an instant its ISO 8601 text. A plain map or JSON body renders as [`decode_document`]
/// reads it. A native body that does not decode is an error.
pub(super) fn render_document_json(bytes: &[u8]) -> crate::Result<serde_json::Value> {
    match super::response_codec::render_native_body_json(bytes)? {
        Some(json) => Ok(json),
        None => decode_document(bytes),
    }
}

/// Decode a stored row that may be schemaless (MessagePack/JSON) or a strict
/// collection's Binary Tuple, dispatching on whether a schema was given.
/// `context` names the caller in the error message.
pub(super) fn decode_document_or_binary_tuple(
    bytes: &[u8],
    strict_schema: Option<&nodedb_types::columnar::StrictSchema>,
    context: &str,
) -> crate::Result<serde_json::Value> {
    match strict_schema {
        Some(schema) => crate::data::executor::strict_format::binary_tuple_to_json(bytes, schema)
            .ok_or_else(|| crate::Error::Serialization {
                format: "binary_tuple".to_string(),
                detail: format!(
                    "{context} ({} bytes) is not a Binary Tuple readable under the \
                         collection's strict schema",
                    bytes.len()
                ),
            }),
        None => decode_document(bytes),
    }
}

/// [`decode_document_or_binary_tuple`] keeping every field's type: a
/// schemaless body through [`decode_document_value`], a strict tuple through
/// `strict_format::binary_tuple_to_row_value`.
pub(super) fn decode_typed_document_or_binary_tuple(
    bytes: &[u8],
    strict_schema: Option<&nodedb_types::columnar::StrictSchema>,
    context: &str,
) -> crate::Result<nodedb_types::Value> {
    match strict_schema {
        Some(schema) => {
            crate::data::executor::strict_format::binary_tuple_to_row_value(bytes, schema)
                .ok_or_else(|| crate::Error::Serialization {
                    format: "binary_tuple".to_string(),
                    detail: format!(
                        "{context} ({} bytes) is not a Binary Tuple readable under the \
                 collection's strict schema",
                        bytes.len()
                    ),
                })
        }
        None => decode_document_value(bytes),
    }
}

/// Encode a resolved typed document (MERGE, `UPDATE ... FROM`) to its wire body: the plain map
/// when it keeps every field's type, else the native object, so a UUID or a
/// decimal a MERGE arm wrote stays typed. See
/// `nodedb_types::value_to_document_body`.
pub(super) fn encode_typed_resolved_body(doc: &nodedb_types::Value) -> crate::Result<Vec<u8>> {
    nodedb_types::value_to_document_body(doc).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("resolved document body: {e}"),
    })
}

/// Convert a document byte blob to `nodedb_types::Value`, preserving native
/// types lost when decoding to `serde_json::Value`. Same detection and
/// full-consumption rules as [`decode_document`]; strict collections should
/// use `strict_format::binary_tuple_to_value` instead.
pub(super) fn decode_document_value(bytes: &[u8]) -> crate::Result<nodedb_types::Value> {
    if bytes.is_empty() {
        return Err(decode_err("document", "empty body"));
    }

    if looks_like_msgpack_map(bytes[0]) {
        return nodedb_types::value_from_msgpack(bytes).map_err(|e| decode_err("msgpack", e));
    }
    if looks_like_msgpack_array(bytes[0]) {
        return decode_tagged_object(bytes);
    }

    // JSON input boundary: parse then convert.
    let json: serde_json::Value = sonic_rs::from_slice(bytes).map_err(|e| decode_err("json", e))?;
    Ok(nodedb_types::Value::from(json))
}

/// Encode a JSON value as MessagePack bytes; falls back to JSON bytes if
/// encoding fails.
pub(super) fn encode_to_msgpack(value: &serde_json::Value) -> Vec<u8> {
    nodedb_types::json_to_msgpack(value).unwrap_or_else(|_| {
        // Fallback: store as JSON if MessagePack encoding fails.
        sonic_rs::to_vec(value).unwrap_or_default()
    })
}

/// Convert JSON bytes to MessagePack bytes, borrowing when nothing changes.
/// A standard msgpack map or unknown bytes pass through borrowed; JSON is
/// parsed and re-encoded (owned). Borrowing the common case is what keeps a
/// whole-scan normalization pass from `memcpy`-ing every document body.
pub(super) fn json_to_msgpack_cow(bytes: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    use std::borrow::Cow;

    if bytes.is_empty() {
        return Cow::Borrowed(bytes);
    }

    // Already a standard MessagePack map? Pass through untouched.
    let first = bytes[0];
    if (0x80..=0x8F).contains(&first) || first == 0xDE || first == 0xDF {
        return Cow::Borrowed(bytes);
    }

    // Try parsing as JSON and converting to MessagePack.
    match sonic_rs::from_slice::<serde_json::Value>(bytes) {
        Ok(value) => Cow::Owned(encode_to_msgpack(&value)),
        Err(_) => Cow::Borrowed(bytes),
    }
}

/// Convert a vector-primary metadata sidecar body (a map whose every value
/// is a `[tag, payload]` array) to the native object `[7, {...}]` a
/// schemaless document body is stored as, so every field keeps its exact
/// type. A document decoder would return the tag arrays verbatim since the
/// outer container still passes every "is this already msgpack?" guard —
/// the caller must route by collection kind, never by inspecting bytes.
/// Bytes that are no tagged map pass through unchanged (borrowed); only the
/// real transcode allocates.
///
/// # Errors
///
/// A decoded sidecar whose native object does not encode. The raw tagged
/// sidecar never stands in for it: a reader would see the tag arrays as values.
pub(super) fn vector_sidecar_to_msgpack_cow(
    bytes: &[u8],
) -> crate::Result<std::borrow::Cow<'_, [u8]>> {
    use std::borrow::Cow;

    if bytes.is_empty() {
        return Ok(Cow::Borrowed(bytes));
    }
    match zerompk::from_msgpack::<std::collections::HashMap<String, nodedb_types::Value>>(bytes) {
        Ok(map) => zerompk::to_msgpack_vec(&nodedb_types::Value::Object(map))
            .map(Cow::Owned)
            .map_err(|error| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("vector sidecar cannot encode as a native object: {error}"),
            }),
        Err(_) => Ok(Cow::Borrowed(bytes)),
    }
}

fn is_standard_msgpack_map(bytes: &[u8]) -> bool {
    let first = bytes[0];
    ((0x80..=0x8F).contains(&first) || first == 0xDE || first == 0xDF)
        && nodedb_query::msgpack_scan::map_header(bytes, 0).is_some()
}

/// Canonicalize a schemaless document for storage: a top-level standard
/// msgpack map, or a native object, which keeps every field's exact type.
///
/// This is the write-path invariant for schemaless collections. Scans should not
/// rely on this helper for repair; new writes must already be canonical.
pub(super) fn canonicalize_document_for_storage(bytes: &[u8]) -> Vec<u8> {
    if bytes.is_empty() {
        return bytes.to_vec();
    }

    if is_standard_msgpack_map(bytes) {
        return bytes.to_vec();
    }

    // A native object is a canonical stored body: it keeps every field's
    // exact type, as the durable put path stores it. Converting it to a
    // plain map would turn a UUID into text.
    if super::response_codec::is_native_row(bytes)
        && nodedb_types::object_msgpack::decode_object(bytes).is_ok()
    {
        return bytes.to_vec();
    }

    if let Ok(val @ nodedb_types::Value::Object(_)) =
        zerompk::from_msgpack::<nodedb_types::Value>(bytes)
    {
        let json = crate::util::wire_json::value_to_wire_json(&val);
        let mp = encode_to_msgpack(&json);
        if is_standard_msgpack_map(&mp) {
            return mp;
        }
    }

    match sonic_rs::from_slice::<serde_json::Value>(bytes) {
        Ok(value) if value.is_object() => {
            let mp = encode_to_msgpack(&value);
            if is_standard_msgpack_map(&mp) {
                return mp;
            }
            bytes.to_vec()
        }
        _ => bytes.to_vec(),
    }
}

#[cfg(test)]
#[path = "doc_format_tests.rs"]
mod tests;
