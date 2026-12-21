// SPDX-License-Identifier: BUSL-1.1

//! Typed decoding of a row payload: native objects keep their field types.

use std::collections::HashMap;

use nodedb_types::{ObjectView, Value};

use super::super::encode::decode_payload_value;
use super::node::{RowContext, RowNode, classify, holds_native_row, native_value, row_error, span};

/// Decode a row payload to a typed `Value`, keeping native field types.
///
/// `context` is the row shape of the payload's producer. A payload with no
/// native object at a row position decodes through [`decode_payload_value`],
/// unchanged. A native object that does not decode fails the call with a
/// serialization error.
pub fn decode_row_payload_value(payload: &[u8], context: RowContext) -> crate::Result<Value> {
    if !holds_native_row(payload, context) {
        return decode_payload_value(payload);
    }
    let (value, end) = decode_row(payload, 0, 0, context)?;
    if end != payload.len() {
        return Err(row_error(
            payload.len(),
            format!(
                "{} trailing bytes after the row payload",
                payload.len() - end
            ),
        ));
    }
    Ok(value)
}

/// Decode one row body, plain or native, to a typed object.
///
/// The body is an object context. A plain map decodes as
/// `value_from_msgpack` reads it, JSON text as [`decode_payload_value`]
/// reads it, and a native object keeps its field types. A body that does not
/// decode fails the call.
pub fn decode_row_body(body: &[u8]) -> crate::Result<Value> {
    if nodedb_query::msgpack_scan::array_header(body, 0).is_some() {
        return native_value(body);
    }
    decode_payload_value(body)
}

/// Decode the value at `pos` with each native row as a typed object.
/// Returns the value and where it ends.
fn decode_row(
    bytes: &[u8],
    pos: usize,
    depth: usize,
    context: RowContext,
) -> crate::Result<(Value, usize)> {
    match classify(bytes, pos, depth, context) {
        RowNode::Plain { end } => {
            let value = nodedb_types::value_from_msgpack(span(bytes, pos, end))
                .map_err(|e| row_error(bytes.len(), e))?;
            Ok((value, end))
        }
        RowNode::Native { end } => Ok((native_value(span(bytes, pos, end))?, end)),
        RowNode::Envelope { end } => {
            let envelope = span(bytes, pos, end);
            let view = ObjectView::new(envelope).map_err(|e| row_error(envelope.len(), e))?;
            let mut fields = HashMap::with_capacity(2);
            for entry in view.fields() {
                let (key, value) = entry.map_err(|e| row_error(envelope.len(), e))?;
                let value = if key == "data" {
                    native_value(value)?
                } else {
                    view.decode_value(value)
                        .map_err(|e| row_error(envelope.len(), e))?
                };
                fields.insert(key.to_owned(), value);
            }
            Ok((Value::Object(fields), end))
        }
        RowNode::List { count, first } => {
            // Every row takes at least one byte of what follows the header.
            let remaining = bytes.len().saturating_sub(first);
            let capacity = nodedb_types::decode_bounds::checked_decode_capacity(
                count,
                std::mem::size_of::<Value>(),
                remaining,
                1,
                count,
                usize::MAX,
            )
            .ok_or_else(|| {
                row_error(
                    bytes.len(),
                    format!("a row array declares {count} rows in {remaining} bytes"),
                )
            })?;
            let mut rows = Vec::with_capacity(capacity);
            let mut at = first;
            for _ in 0..count {
                if at >= bytes.len() {
                    return Err(row_error(
                        bytes.len(),
                        format!("a row array of {count} rows ends after {} rows", rows.len()),
                    ));
                }
                let (row, end) = decode_row(bytes, at, depth + 1, context)?;
                rows.push(row);
                at = end;
            }
            Ok((Value::Array(rows), at))
        }
    }
}

#[cfg(test)]
#[path = "value_tests.rs"]
mod tests;
