// SPDX-License-Identifier: BUSL-1.1

//! In-memory document sort.

use super::compare::{SortValues, compare_sort_values, eval_sort_values};
use nodedb_physical::physical_plan::SortKeySpec;

/// Sort stored rows by the ORDER BY terms. `decimal_keys` flags the keys
/// `decimal_sort_keys` found `DECIMAL`, and is empty for a collection with
/// no strict schema.
pub(in crate::data::executor) fn sort_rows(
    rows: &mut [(String, Vec<u8>)],
    sort_keys: &[SortKeySpec],
    decimal_keys: &[bool],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if sort_keys.is_empty() {
        return Ok(());
    }

    sort_rows_by_values(rows, sort_keys, decimal_keys, crs)
}

/// Evaluate native keys once per row before comparison.
fn sort_rows_by_values(
    rows: &mut [(String, Vec<u8>)],
    sort_keys: &[SortKeySpec],
    decimal_keys: &[bool],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    let values: Vec<SortValues> = rows
        .iter()
        .map(|(_, bytes)| eval_sort_values(bytes, sort_keys, crs))
        .collect::<crate::Result<Vec<_>>>()?;

    let mut indices: Vec<usize> = (0..rows.len()).collect();
    indices
        .sort_by(|&ai, &bi| compare_sort_values(&values[ai], &values[bi], sort_keys, decimal_keys));

    drop(values);
    apply_permutation(rows, indices)
}

/// Apply a permutation to rows using the sorted index order.
///
/// `indices[i]` = the original row index that should appear at position `i`.
///
/// Returns `Err` if `indices` is not a valid permutation of `0..rows.len()`:
/// an out-of-range index or a duplicate (slot already consumed) both surface as
/// `crate::Error::Internal` rather than silently producing sentinel rows.
pub(in crate::data::executor) fn apply_permutation(
    rows: &mut [(String, Vec<u8>)],
    indices: Vec<usize>,
) -> crate::Result<()> {
    // Wrap each row in `Option` so we can move individual elements out by
    // index without cloning. Each slot is taken exactly once during the
    // scatter, so no element is ever double-moved.
    let mut src: Vec<Option<(String, Vec<u8>)>> =
        rows.iter_mut().map(|r| Some(std::mem::take(r))).collect();
    let n = src.len();
    for (target_pos, &src_idx) in indices.iter().enumerate() {
        // Checked access: out-of-range index is an invariant violation.
        let slot = src.get_mut(src_idx).ok_or_else(|| crate::Error::Internal {
            detail: format!(
                "apply_permutation: index {src_idx} out of range (len={n}, target_pos={target_pos})"
            ),
        })?;
        // None means this slot was already consumed — duplicate index in `indices`.
        let row = slot.take().ok_or_else(|| crate::Error::Internal {
            detail: format!(
                "apply_permutation: duplicate index {src_idx} at target_pos={target_pos} (len={n})"
            ),
        })?;
        rows[target_pos] = row;
    }
    Ok(())
}

#[cfg(test)]
#[path = "in_memory_tests.rs"]
mod tests;
