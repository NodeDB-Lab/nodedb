// SPDX-License-Identifier: BUSL-1.1

//! The most bytes one `RETURNING` row encodes to, from the list alone.
//!
//! The payload is a `RowsPayload`: a two-key map of the column names and
//! one array of cells per row. For one row of `n` items it is at most
//!
//! ```text
//! envelope(n) + Σ str(name_i) + Σ literal_i + columns × cell
//! ```
//!
//! - `envelope(n)`: the map header, the `columns` and `rows` keys, and the
//!   three array headers.
//! - `str(name_i)`: a column name and its string header.
//! - `literal_i`: a literal item's exact cell, the largest under any
//!   announced type.
//! - `cell`: the most bytes a column cell renders to. A column cell holds a
//!   stored field, an added column's default, a mask or a hash. Its source
//!   is at most `MAX_ROW_IMAGE_BYTES` bytes, so it renders within
//!   [`native_cell_bound`] of that.

use nodedb_types::{
    MAX_ADDED_COLUMN_IMAGE_BYTES, MAX_ROW_IMAGE_BYTES, NativeCell, Value, native_cell_bound,
};

use crate::control::security::redaction::{HASH_REDACTION_TEXT_BYTES, MAX_REDACTION_MASK_BYTES};
use crate::control::server::response_shape::returning::retype_cell;
use crate::control::server::response_shape::types::DdlColType;

/// The bytes of a MessagePack string, array or map header for `len`
/// entries or bytes, by the widths `fix`, 8-bit and wider forms take.
fn header_bytes(len: usize, fix_max: usize, has_8bit: bool) -> usize {
    if len <= fix_max {
        1
    } else if has_8bit && len <= usize::from(u8::MAX) {
        2
    } else if len <= usize::from(u16::MAX) {
        3
    } else {
        5
    }
}

/// The encoded bytes of a string of `len` bytes.
pub(super) fn string_bytes(len: usize) -> usize {
    len.saturating_add(header_bytes(len, 31, true))
}

/// The encoded bytes of an array header for `len` items.
fn array_header_bytes(len: usize) -> usize {
    header_bytes(len, 15, false)
}

/// The bytes of a one-row `RowsPayload` of `columns` cells beyond its names
/// and cells: the two-key map header, the `columns` and `rows` keys, the
/// names array header, the one-row array header and the cell array header.
pub(super) fn envelope_bytes(columns: usize) -> usize {
    let names_array = array_header_bytes(columns);
    1 + string_bytes("columns".len())
        + names_array
        + string_bytes("rows".len())
        + array_header_bytes(1)
        + names_array
}

/// The most bytes a column cell renders to: a stored field, a default or a
/// mask, retyped to its announced type, or a hash.
pub(super) fn column_cell_bytes() -> usize {
    let source = MAX_ROW_IMAGE_BYTES
        .max(MAX_ADDED_COLUMN_IMAGE_BYTES)
        .max(MAX_REDACTION_MASK_BYTES);
    native_cell_bound(source).max(string_bytes(HASH_REDACTION_TEXT_BYTES))
}

/// Every type a cell can be announced as. A literal cell is retyped to its
/// announced type, which the plan does not carry.
const ANNOUNCED_TYPES: [DdlColType; 17] = [
    DdlColType::Text,
    DdlColType::Int8,
    DdlColType::Int4,
    DdlColType::Int2,
    DdlColType::Float8,
    DdlColType::Float4,
    DdlColType::Bool,
    DdlColType::Bytea,
    DdlColType::Json,
    DdlColType::Jsonb,
    DdlColType::Timestamp,
    DdlColType::Timestamptz,
    DdlColType::Varchar,
    DdlColType::Float4Array,
    DdlColType::Float8Array,
    DdlColType::Numeric,
    DdlColType::Uuid,
];

/// The exact bytes a literal's cell renders to, the largest under any
/// announced type. `None` when the literal does not encode.
pub(super) fn literal_cell_bytes(literal: &Value) -> Option<usize> {
    ANNOUNCED_TYPES.iter().try_fold(0usize, |largest, ty| {
        let mut cell = literal.clone();
        retype_cell(*ty, &mut cell);
        let bytes = zerompk::to_msgpack_vec(&NativeCell(cell)).ok()?;
        Some(largest.max(bytes.len()))
    })
}

#[cfg(test)]
#[path = "payload_bound_tests.rs"]
mod tests;
