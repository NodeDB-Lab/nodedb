// SPDX-License-Identifier: BUSL-1.1

//! JSON text rendering of a row payload for pgwire / HTTP output.
//!
//! One rule decides a typed value's JSON on every path: a native value
//! renders through [`value_to_wire_json`], the renderer HTTP rows and pgwire
//! composite cells already use for a typed `Value`. A Decimal is a JSON
//! string of its exact digits and scale (`"1.50"`), never a JSON number. A
//! UUID is its text. An instant is ISO 8601 text. Bytes are unpadded base64.
//! Plain-stored bytes keep their transcoder rendering: a plain map holds no
//! Decimal, only the text a Decimal was written as, which is the same JSON
//! string.

use nodedb_types::ObjectView;

use super::super::encode::decode_payload_to_json;
use super::node::{RowContext, RowNode, classify, holds_native_row, native_value, row_error, span};
use crate::util::wire_json::value_to_wire_json;

/// Decode a row payload to JSON text under `context`.
///
/// A payload with no native object at a row position renders exactly as
/// [`decode_payload_to_json`] renders it. A native object that does not
/// decode fails the call.
pub fn decode_row_payload_to_json(payload: &[u8], context: RowContext) -> crate::Result<String> {
    if !holds_native_row(payload, context) {
        return Ok(decode_payload_to_json(payload));
    }
    let (value, end) = json_row(payload, 0, 0, context)?;
    if end != payload.len() {
        return Err(row_error(
            payload.len(),
            format!(
                "{} trailing bytes after the row payload",
                payload.len() - end
            ),
        ));
    }
    serde_json::to_string(&value).map_err(|e| row_error(payload.len(), e))
}

/// Render a document body as JSON when it is a native object.
///
/// `None` when the body is not a native object: the caller renders it with
/// its plain decoder. A native object renders through [`value_to_wire_json`].
/// A native object that does not decode fails the call.
pub fn render_native_body_json(body: &[u8]) -> crate::Result<Option<serde_json::Value>> {
    if nodedb_query::msgpack_scan::array_header(body, 0).is_none() {
        return Ok(None);
    }
    Ok(Some(value_to_wire_json(&native_value(body)?)))
}

/// Decode a stored document body to the JSON tree its plain form reads as.
///
/// For internal consumers whose logic reads a JSON tree: a native body reads
/// exactly as the plain body of the same values does (a Decimal is its text,
/// an instant its ISO 8601 text), so a lock key, a hash or a filter computed
/// from either form agrees. A plain map reads as `json_from_msgpack` reads
/// it. A body that does not decode fails the call.
pub fn decode_body_plain_json(body: &[u8]) -> crate::Result<serde_json::Value> {
    if nodedb_query::msgpack_scan::array_header(body, 0).is_none() {
        return nodedb_types::json_from_msgpack(body).map_err(|e| row_error(body.len(), e));
    }
    let value = native_value(body)?;
    let plain = nodedb_types::value_to_msgpack(&value).map_err(|e| row_error(body.len(), e))?;
    nodedb_types::json_from_msgpack(&plain).map_err(|e| row_error(body.len(), e))
}

/// Render the value at `pos` as JSON. Returns the value and where it ends.
fn json_row(
    bytes: &[u8],
    pos: usize,
    depth: usize,
    context: RowContext,
) -> crate::Result<(serde_json::Value, usize)> {
    match classify(bytes, pos, depth, context) {
        RowNode::Plain { end } => Ok((plain_json(span(bytes, pos, end))?, end)),
        RowNode::Native { end } => Ok((
            value_to_wire_json(&native_value(span(bytes, pos, end))?),
            end,
        )),
        RowNode::Envelope { end } => {
            let envelope = span(bytes, pos, end);
            let view = ObjectView::new(envelope).map_err(|e| row_error(envelope.len(), e))?;
            let mut fields = serde_json::Map::new();
            for entry in view.fields() {
                let (key, value) = entry.map_err(|e| row_error(envelope.len(), e))?;
                let value = if key == "data" {
                    value_to_wire_json(&native_value(value)?)
                } else {
                    plain_json(value)?
                };
                fields.insert(key.to_owned(), value);
            }
            Ok((serde_json::Value::Object(fields), end))
        }
        RowNode::List { count, first } => {
            let mut rows = Vec::with_capacity(count.min(bytes.len()));
            let mut at = first;
            for _ in 0..count {
                if at >= bytes.len() {
                    return Err(row_error(
                        bytes.len(),
                        format!("a row array of {count} rows ends after {} rows", rows.len()),
                    ));
                }
                let (row, end) = json_row(bytes, at, depth + 1, context)?;
                rows.push(row);
                at = end;
            }
            Ok((serde_json::Value::Array(rows), at))
        }
    }
}

/// Plain msgpack bytes as the transcoder renders them.
fn plain_json(bytes: &[u8]) -> crate::Result<serde_json::Value> {
    let text =
        nodedb_types::msgpack_to_json_string(bytes).map_err(|e| row_error(bytes.len(), e))?;
    sonic_rs::from_str(&text).map_err(|e| row_error(bytes.len(), e))
}

#[cfg(test)]
#[path = "json_tests.rs"]
mod tests;
