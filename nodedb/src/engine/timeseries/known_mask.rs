// SPDX-License-Identifier: BUSL-1.1

//! Bitmasks of the rows whose cell is not SQL NULL.

use nodedb_query::simd_filter::{self, FilterSimdRuntime};

use super::columnar_memtable::{ColumnData, NULL_SYMBOL_ID};

/// Bitmask of rows whose cell in `col_data` is non-NULL (`known`), shared
/// across columnar and timeseries vectorized filter paths. A stored NaN is a
/// value, so its row is set.
pub(crate) fn known_mask(
    rt: &FilterSimdRuntime,
    col_data: &ColumnData,
    row_count: usize,
) -> Vec<u64> {
    match col_data {
        ColumnData::Symbol(ids) => (rt.ne_u32)(&ids[..row_count.min(ids.len())], NULL_SYMBOL_ID),
        ColumnData::Float64(cells) => cells_mask(cells.valid(), row_count),
        ColumnData::Int64(cells) | ColumnData::Timestamp(cells) => {
            cells_mask(cells.valid(), row_count)
        }
        ColumnData::DictEncoded { valid, .. } => valid_mask(valid, row_count),
        ColumnData::Decimal(_) | ColumnData::Uuid(_) | ColumnData::Bool(_) => {
            let mut known = vec![0u64; simd_filter::words_for(row_count)];
            for row in (0..row_count).filter(|row| !col_data.is_null(*row)) {
                known[row / 64] |= 1u64 << (row % 64);
            }
            known
        }
    }
}

/// The non-NULL mask of a number or time column. `valid` is `None` when no
/// cell is NULL.
fn cells_mask(valid: Option<&[bool]>, row_count: usize) -> Vec<u64> {
    valid.map_or_else(
        || simd_filter::bitmask_all(row_count),
        |valid| valid_mask(valid, row_count),
    )
}

/// Pack a `&[bool]` validity slice into a `u64` bitmask.
pub(crate) fn valid_mask(valid: &[bool], row_count: usize) -> Vec<u64> {
    let mut known = vec![0u64; simd_filter::words_for(row_count)];
    for (row, &ok) in valid.iter().take(row_count).enumerate() {
        if ok {
            known[row / 64] |= 1u64 << (row % 64);
        }
    }
    known
}
