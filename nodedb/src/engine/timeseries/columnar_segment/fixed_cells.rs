// SPDX-License-Identifier: BUSL-1.1

//! The on-disk cell layout of the decimal, UUID and boolean columns.
//!
//! Each cell is fixed-width and carries its own validity byte, so a NULL
//! cell needs no separate bitmap:
//!
//! - DECIMAL: `[valid][16 bytes of rust_decimal::Decimal::serialize]`.
//! - UUID: `[valid][16 bytes]`.
//! - BOOLEAN: one byte, `0` false, `1` true, `2` NULL.
//!
//! A NULL decimal or UUID cell writes zero payload bytes. The raw cells then
//! pass through the codec's bytes pipeline.

use super::error::SegmentError;

/// Bytes one DECIMAL or UUID cell takes: the validity byte and 16 bytes.
const WIDE_CELL: usize = 17;

const BOOL_FALSE: u8 = 0;
const BOOL_TRUE: u8 = 1;
const BOOL_NULL: u8 = 2;

/// The raw cells of a 16-byte column.
pub(super) fn wide_cells_to_bytes(cells: &[Option<[u8; 16]>]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(cells.len() * WIDE_CELL);
    for cell in cells {
        match cell {
            Some(bytes) => {
                raw.push(1);
                raw.extend_from_slice(bytes);
            }
            None => {
                raw.push(0);
                raw.extend_from_slice(&[0; 16]);
            }
        }
    }
    raw
}

/// Read the raw cells of a 16-byte column.
pub(super) fn wide_cells_from_bytes(raw: &[u8]) -> Result<Vec<Option<[u8; 16]>>, SegmentError> {
    if !raw.len().is_multiple_of(WIDE_CELL) {
        return Err(SegmentError::Corrupt(format!(
            "16-byte cell column of {} bytes is not a whole number of {WIDE_CELL}-byte cells",
            raw.len()
        )));
    }
    raw.as_chunks::<WIDE_CELL>()
        .0
        .iter()
        .map(|cell| match cell[0] {
            0 => Ok(None),
            1 => {
                let mut bytes = [0u8; 16];
                bytes.copy_from_slice(&cell[1..]);
                Ok(Some(bytes))
            }
            other => Err(SegmentError::Corrupt(format!(
                "16-byte cell has validity byte {other}, expected 0 or 1"
            ))),
        })
        .collect()
}

/// The raw cells of a DECIMAL column.
pub(super) fn decimal_cells_to_bytes(cells: &[Option<rust_decimal::Decimal>]) -> Vec<u8> {
    let wide: Vec<Option<[u8; 16]>> = cells.iter().map(|d| d.map(|d| d.serialize())).collect();
    wide_cells_to_bytes(&wide)
}

/// Read the raw cells of a DECIMAL column. A cell whose scale is past
/// `rust_decimal`'s maximum is corrupt.
pub(super) fn decimal_cells_from_bytes(
    raw: &[u8],
) -> Result<Vec<Option<rust_decimal::Decimal>>, SegmentError> {
    wide_cells_from_bytes(raw)?
        .into_iter()
        .map(|cell| {
            cell.map(|bytes| {
                // Byte 2 of the serialized form is the scale.
                if u32::from(bytes[2]) > rust_decimal::Decimal::MAX_SCALE {
                    return Err(SegmentError::Corrupt(format!(
                        "decimal cell has scale {}, past the maximum {}",
                        bytes[2],
                        rust_decimal::Decimal::MAX_SCALE
                    )));
                }
                Ok(rust_decimal::Decimal::deserialize(bytes))
            })
            .transpose()
        })
        .collect()
}

/// The raw cells of a BOOLEAN column.
pub(super) fn bool_cells_to_bytes(cells: &[Option<bool>]) -> Vec<u8> {
    cells
        .iter()
        .map(|cell| match cell {
            Some(false) => BOOL_FALSE,
            Some(true) => BOOL_TRUE,
            None => BOOL_NULL,
        })
        .collect()
}

/// Read the raw cells of a BOOLEAN column.
pub(super) fn bool_cells_from_bytes(raw: &[u8]) -> Result<Vec<Option<bool>>, SegmentError> {
    raw.iter()
        .map(|byte| match *byte {
            BOOL_FALSE => Ok(Some(false)),
            BOOL_TRUE => Ok(Some(true)),
            BOOL_NULL => Ok(None),
            other => Err(SegmentError::Corrupt(format!(
                "boolean cell byte {other}, expected 0, 1 or 2"
            ))),
        })
        .collect()
}

#[cfg(test)]
#[path = "fixed_cells_tests.rs"]
mod tests;
