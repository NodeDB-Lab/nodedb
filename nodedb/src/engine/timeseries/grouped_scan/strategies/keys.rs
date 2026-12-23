// SPDX-License-Identifier: BUSL-1.1

//! Integer group keys: packing a row's group columns into `u64` parts,
//! hashing them, and resolving them back to the typed key emission reads.

use super::super::super::columnar_memtable::ColumnData;
use super::super::group_key::{GroupCell, GroupKey, key_cell};
use super::super::types::ResolvedSchema;

/// Integer group key for local (per-source) grouping.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum IntGroupKey {
    None,
    SingleU32(u32),
    Multi(Vec<u64>),
}

/// FxHash-style multiplicative hash over a slice of u64 values.
///
/// Used by `aggregate_two_level` to assign rows to buckets in Phase 1.
#[inline]
pub(super) fn fx_hash_key(key: &[u64]) -> u64 {
    let mut hash: u64 = 0;
    for &v in key {
        hash = hash.wrapping_mul(0x517cc1b727220a95).wrapping_add(v);
    }
    hash
}

/// Pack one group column's cell at `row_idx` into a `u64` key part.
///
/// Symbols and integers pack as their value, floats as their bit pattern,
/// and a time column as its millisecond count. An interned column packs as
/// its code ([`super::super::exact_keys`]), a BOOLEAN as `0` false, `1` true,
/// `2` NULL. A column whose data is absent or of the wrong shape packs as
/// `u64::MAX`.
///
/// A number or time column that holds a NULL is interned before a strategy
/// runs, so its raw values are never packed.
#[inline]
pub(super) fn key_part(data: Option<&ColumnData>, row_idx: usize) -> u64 {
    match data {
        Some(ColumnData::Symbol(ids)) => u64::from(ids[row_idx]),
        Some(ColumnData::Int64(cells)) | Some(ColumnData::Timestamp(cells)) => {
            cells.values()[row_idx] as u64
        }
        Some(ColumnData::Float64(cells)) => cells.values()[row_idx].to_bits(),
        Some(ColumnData::Bool(cells)) => match cells[row_idx] {
            Some(false) => 0,
            Some(true) => 1,
            None => 2,
        },
        Some(ColumnData::Decimal(_) | ColumnData::Uuid(_) | ColumnData::DictEncoded { .. })
        | None => u64::MAX,
    }
}

pub(super) fn build_generic_key(
    resolved: &ResolvedSchema,
    columns: &[Option<&ColumnData>],
    row_idx: usize,
) -> Vec<u64> {
    resolved
        .group_cols
        .iter()
        .map(|&(idx, _)| key_part(columns[idx], row_idx))
        .collect()
}

/// The key cells of packed GROUP BY `parts`, one per GROUP BY column.
///
/// `columns` is the source's column data: a GROUP BY column the source holds
/// no data for is NULL in every row. See [`key_cell`] for each cell.
pub(super) fn key_cells<'a>(
    parts: &[u64],
    resolved: &ResolvedSchema,
    columns: &[Option<&ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
) -> Vec<GroupCell> {
    resolved
        .group_cols
        .iter()
        .zip(parts)
        .enumerate()
        .map(|(position, (&(col_idx, ty), &part))| {
            let present = columns.get(col_idx).is_some_and(Option::is_some);
            key_cell(
                ty,
                part,
                present,
                sym_lookup(col_idx),
                resolved.group_reps.get(&position),
            )
        })
        .collect()
}

/// The typed group key of an integer key, with no time bucket.
pub(super) fn resolve_group_key<'a>(
    key: &IntGroupKey,
    resolved: &ResolvedSchema,
    columns: &[Option<&ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
) -> GroupKey {
    let cells = match key {
        IntGroupKey::None => Vec::new(),
        IntGroupKey::SingleU32(id) => key_cells(&[u64::from(*id)], resolved, columns, sym_lookup),
        IntGroupKey::Multi(parts) => key_cells(parts, resolved, columns, sym_lookup),
    };
    GroupKey {
        bucket: None,
        cells,
    }
}

#[cfg(test)]
#[path = "keys_tests.rs"]
mod tests;
