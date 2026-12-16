// SPDX-License-Identifier: Apache-2.0

// Structural sparse-tile decoder — symmetric to tile_encode.
//
// Validates the version byte, dispatches on CodecTag, and reconstructs
// a SparseTile from the structural payload. A payload whose first byte is
// no CodecTag is corruption.

use crate::codec::attr_col::decode_attr_col;
use crate::codec::column_codec::{decode_row_kinds, decode_surrogates, decode_timestamps_col};
use crate::codec::coord_rle::decode_coord_axis_rle;
use crate::codec::frame::{take_bytes, take_len};
use crate::codec::limits::{
    MAX_ATTRS_PER_TILE, MAX_AXES_PER_TILE, MAX_CELLS_PER_TILE, check_decoded_size, checked_capacity,
};
use crate::codec::tag::{CodecTag, peek_tag};
use crate::error::{ArrayError, ArrayResult};
use crate::tile::mbr::{MbrBuilder, TileMBR};
use crate::tile::sparse_tile::{DimDict, RowKind, SparseTile};
use crate::types::cell_value::value::CellValue;
use crate::types::coord::value::CoordValue;

const SUPPORTED_PAYLOAD_VERSION: u8 = 1;

fn read_framed<'a>(data: &'a [u8], pos: &mut usize) -> ArrayResult<&'a [u8]> {
    let len = take_len(data, pos, "framed block: truncated length")?;
    take_bytes(data, pos, len, "framed block: body truncated")
}

/// Decode a tile payload previously written by `encode_sparse_tile`.
///
/// The `payload` slice must start at the tag byte (i.e. after BlockFraming
/// has been unwrapped by the segment reader). A structural payload stores no
/// MBR, so this rebuilds it from the rows. A segment reader holds the MBR in
/// the tile's footer entry and decodes with [`decode_sparse_tile_with_mbr`].
pub fn decode_sparse_tile(payload: &[u8]) -> ArrayResult<SparseTile> {
    decode_sparse_tile_inner(payload, None)
}

/// Decode a tile payload whose MBR is `stored_mbr`, the one its segment
/// footer entry holds. A raw payload carries its own MBR and keeps it.
pub fn decode_sparse_tile_with_mbr(payload: &[u8], stored_mbr: TileMBR) -> ArrayResult<SparseTile> {
    decode_sparse_tile_inner(payload, Some(stored_mbr))
}

fn decode_sparse_tile_inner(
    payload: &[u8],
    stored_mbr: Option<TileMBR>,
) -> ArrayResult<SparseTile> {
    if payload.len() < 2 {
        return Err(ArrayError::SegmentCorruption {
            detail: "sparse tile payload too short".into(),
        });
    }

    let tag_result = peek_tag(payload).ok_or_else(|| ArrayError::SegmentCorruption {
        detail: format!(
            "sparse tile payload has unknown tag byte: {:#04x}",
            payload[0]
        ),
    })?;

    let version = payload[1];
    if version != SUPPORTED_PAYLOAD_VERSION {
        return Err(ArrayError::SegmentCorruption {
            detail: format!("unsupported tile payload version: {version}"),
        });
    }

    match tag_result {
        CodecTag::Raw => decode_raw(&payload[2..]),
        CodecTag::Structural => decode_structural(&payload[2..], stored_mbr),
    }
}

fn decode_raw(body: &[u8]) -> ArrayResult<SparseTile> {
    let tile: SparseTile =
        zerompk::from_msgpack(body).map_err(|e| ArrayError::SegmentCorruption {
            detail: format!("raw tile decode: {e}"),
        })?;
    tile.check_stored_identities()?;
    validate_dim_dicts(&tile.dim_dicts, tile.row_count())?;
    Ok(tile)
}

fn decode_structural(body: &[u8], stored_mbr: Option<TileMBR>) -> ArrayResult<SparseTile> {
    let mut pos = 0;

    let cell_count = take_len(body, &mut pos, "structural tile: truncated cell count")?;
    check_decoded_size(cell_count, MAX_CELLS_PER_TILE, "cell_count")?;
    let axis_count = take_len(body, &mut pos, "structural tile: truncated axis count")?;
    let axis_capacity = checked_capacity(
        axis_count,
        MAX_AXES_PER_TILE,
        body.len() - pos,
        4,
        "axis_count",
    )?;

    // Coordinate axes.
    let mut dim_dicts = Vec::with_capacity(axis_capacity);
    for _ in 0..axis_count {
        let axis_bytes = read_framed(body, &mut pos)?;
        let mut inner_pos = 0;
        let dict = decode_coord_axis_rle(axis_bytes, &mut inner_pos)?;
        dim_dicts.push(dict);
    }
    validate_dim_dicts(&dim_dicts, cell_count)?;

    // Surrogates: live rows only, in row order.
    let surr_bytes = read_framed(body, &mut pos)?;
    let live_surrogates = decode_surrogates(surr_bytes)?;

    // Row kinds.
    let rk_bytes = read_framed(body, &mut pos)?;
    let row_kinds = decode_row_kinds(rk_bytes)?;

    // system_from_ms placeholder (not stored in SparseTile, just skip).
    let _sys_bytes = read_framed(body, &mut pos)?;

    // valid_from_ms.
    let vf_bytes = read_framed(body, &mut pos)?;
    let valid_from_ms = decode_timestamps_col(vf_bytes)?;

    // valid_until_ms.
    let vu_bytes = read_framed(body, &mut pos)?;
    let valid_until_ms = decode_timestamps_col(vu_bytes)?;

    // Attr columns.
    let attr_count = take_len(body, &mut pos, "structural tile: truncated attr count")?;
    let attr_capacity = checked_capacity(
        attr_count,
        MAX_ATTRS_PER_TILE,
        body.len() - pos,
        4,
        "attr_count",
    )?;

    // An attr column holds one value per live row.
    let live_rows = row_kinds
        .iter()
        .filter(|&&kind| kind == RowKind::Live.as_u8())
        .count();
    let mut attr_cols = Vec::with_capacity(attr_capacity);
    for _ in 0..attr_count {
        let col_bytes = read_framed(body, &mut pos)?;
        let col = decode_attr_col(col_bytes, live_rows)?;
        attr_cols.push(col);
    }

    // Validate sizes match cell_count.
    check_col_len(row_kinds.len(), cell_count, "row kind")?;
    check_col_len(valid_from_ms.len(), cell_count, "valid_from_ms")?;
    check_col_len(valid_until_ms.len(), cell_count, "valid_until_ms")?;
    let surrogates = spread_live_surrogates(&row_kinds, live_surrogates)?;
    // The structural payload stores no MBR. Readers count and bound a tile by
    // its MBR: the segment footer's copy when the caller has it, else one
    // rebuilt from the decoded rows.
    let mbr = match stored_mbr {
        Some(mbr) => mbr,
        None => rebuild_mbr(&dim_dicts, &attr_cols, &row_kinds)?,
    };

    let tile = SparseTile {
        dim_dicts,
        attr_cols,
        surrogates,
        valid_from_ms,
        valid_until_ms,
        row_kinds,
        mbr,
    };
    tile.check_stored_identities()?;
    Ok(tile)
}

fn validate_dim_dicts(dim_dicts: &[DimDict], cell_count: usize) -> ArrayResult<()> {
    for (axis, dict) in dim_dicts.iter().enumerate() {
        if dict.indices.len() != cell_count {
            return Err(ArrayError::SegmentCorruption {
                detail: format!(
                    "tile axis {axis} has {} indices, expected {cell_count}",
                    dict.indices.len()
                ),
            });
        }
        let cardinality = dict.values.len();
        for (row, &idx) in dict.indices.iter().enumerate() {
            if (idx as usize) >= cardinality {
                return Err(ArrayError::SegmentCorruption {
                    detail: format!(
                        "tile axis {axis} row {row} index {idx} out of bounds for dictionary cardinality {cardinality}"
                    ),
                });
            }
        }
    }
    Ok(())
}

fn check_col_len(actual: usize, expected: usize, col_name: &str) -> ArrayResult<()> {
    if actual != expected {
        return Err(ArrayError::SegmentCorruption {
            detail: format!("structural tile: {col_name} count {actual} != cell_count {expected}"),
        });
    }
    Ok(())
}

/// The MBR the tile builder folds for these rows: every live row's coords
/// and attrs, and no sentinel row. Attr columns hold one value per live row.
fn rebuild_mbr(
    dim_dicts: &[DimDict],
    attr_cols: &[Vec<CellValue>],
    row_kinds: &[u8],
) -> ArrayResult<TileMBR> {
    let mut mbr = MbrBuilder::new(dim_dicts.len(), attr_cols.len());
    let mut coord: Vec<CoordValue> = Vec::with_capacity(dim_dicts.len());
    let mut attrs: Vec<CellValue> = Vec::with_capacity(attr_cols.len());
    let mut live = 0usize;
    for (row, &kind) in row_kinds.iter().enumerate() {
        if RowKind::from_u8(kind)? != RowKind::Live {
            continue;
        }
        coord.clear();
        for dict in dim_dicts {
            let value = dict
                .indices
                .get(row)
                .and_then(|&i| dict.values.get(i as usize))
                .ok_or_else(|| ArrayError::SegmentCorruption {
                    detail: format!("structural tile: row {row} has no coordinate on an axis"),
                })?;
            coord.push(value.clone());
        }
        attrs.clear();
        for col in attr_cols {
            let value = col.get(live).ok_or_else(|| ArrayError::SegmentCorruption {
                detail: format!("structural tile: live row {live} has no value in an attr column"),
            })?;
            attrs.push(value.clone());
        }
        mbr.fold(&coord, &attrs);
        live += 1;
    }
    Ok(mbr.build())
}

/// Place the live-row surrogate column back onto every row: a live row takes
/// the next surrogate, a tombstone or erasure row holds none. The column must
/// hold exactly one surrogate per live row.
fn spread_live_surrogates(
    row_kinds: &[u8],
    live_surrogates: Vec<nodedb_types::Surrogate>,
) -> ArrayResult<Vec<Option<nodedb_types::Surrogate>>> {
    let live_count = live_surrogates.len();
    let mut live = live_surrogates.into_iter();
    let mut surrogates = Vec::with_capacity(row_kinds.len());
    for (row, &kind) in row_kinds.iter().enumerate() {
        if RowKind::from_u8(kind)? == RowKind::Live {
            let surrogate = live.next().ok_or_else(|| ArrayError::SegmentCorruption {
                detail: format!(
                    "structural tile: live row {row} has no surrogate ({live_count} stored)"
                ),
            })?;
            surrogates.push(Some(surrogate));
        } else {
            surrogates.push(None);
        }
    }
    if live.next().is_some() {
        return Err(ArrayError::SegmentCorruption {
            detail: format!("structural tile: {live_count} surrogates stored for fewer live rows"),
        });
    }
    Ok(surrogates)
}

#[cfg(test)]
#[path = "tile_decode_tests.rs"]
mod tests;
