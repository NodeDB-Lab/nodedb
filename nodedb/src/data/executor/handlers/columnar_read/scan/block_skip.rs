// SPDX-License-Identifier: BUSL-1.1

//! Block-boundary surrogate prefilter for the live memtable.

use nodedb_types::Surrogate;
use nodedb_types::surrogate_bitmap::SurrogateBitmap;

/// Whether the whole live memtable can be skipped before any row decoding.
///
/// True when the prefilter is empty, or when none of the memtable's recorded
/// surrogates fall within the bitmap's `[min, max]` range. A memtable with no
/// recorded surrogate at all cannot be block-skipped: the row-boundary check
/// decides each of its rows.
pub(super) fn memtable_block_skipped(
    bitmap: &SurrogateBitmap,
    surrogates: &[Option<Surrogate>],
) -> bool {
    if bitmap.is_empty() {
        return true;
    }
    let (mt_min, mt_max) = surrogates
        .iter()
        .flatten()
        .fold((u32::MAX, u32::MIN), |(lo, hi), s| {
            (lo.min(s.0), hi.max(s.0))
        });
    if mt_min > mt_max {
        return false;
    }
    // The bitmap is non-empty, so both bounds are `Some`; the `None` arm is
    // the type-level fallback and never skips a block.
    match (bitmap.0.min(), bitmap.0.max()) {
        (Some(bm_min), Some(bm_max)) => bm_max < mt_min || bm_min > mt_max,
        _ => false,
    }
}

#[cfg(test)]
#[path = "block_skip_tests.rs"]
mod tests;
