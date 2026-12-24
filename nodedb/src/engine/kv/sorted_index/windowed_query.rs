// SPDX-License-Identifier: BUSL-1.1

//! Filtered query helpers for sorted indexes.
//!
//! Handles time-windowed queries and live-key TTL filtering where only entries
//! inside the current window and not expired at `now_ms` participate in
//! `rank`, `top_k`, `range`, and `count`. An entry with no decodable timestamp
//! is outside every window.
//!
//! Performance: uses `for_each_in_order` with early termination instead of
//! materializing all entries. `filtered_top_k(10)` stops as soon as 10 visible
//! entries are collected, and `filtered_range` stops as soon as every
//! candidate in the score slice has been visited.

use super::manager::SortedIndexDef;
use super::timestamp::decode_column_timestamp;
use super::tree::OrderStatTree;
use super::window::WindowBounds;

/// Internal state for a sorted index (definition + tree).
pub(super) struct SortedIndexRef<'a> {
    pub def: &'a SortedIndexDef,
    pub tree: &'a OrderStatTree,
}

/// Optional entry predicate for [`SortedIndex`](super::index::SortedIndex) reads.
pub(super) type LiveFilter<'a> = Option<&'a dyn Fn(&[u8]) -> bool>;

/// Filtered rank: count visible entries up to and including `primary_key`.
///
/// `None` when `primary_key` is absent, outside `bounds`, or rejected by `is_live`.
pub(super) fn filtered_rank(
    idx: &SortedIndexRef<'_>,
    primary_key: &[u8],
    bounds: Option<WindowBounds>,
    is_live: LiveFilter<'_>,
) -> Option<u32> {
    if is_live.is_some_and(|live| !live(primary_key)) {
        return None;
    }
    let target_sort = idx.tree.get_sort_key(primary_key)?;
    if let Some(b) = bounds
        && !entry_in_window(idx.def, target_sort, &b)
    {
        return None;
    }

    let mut rank = 0u32;
    let mut found = false;

    idx.tree.for_each_in_order(|sort_key, pk| {
        if !entry_visible(idx.def, sort_key, pk, bounds.as_ref(), is_live) {
            return true;
        }
        rank += 1;
        if pk == primary_key && sort_key == target_sort {
            found = true;
            return false;
        }
        true
    });

    if found { Some(rank) } else { None }
}

/// Filtered top-k: collect top K visible entries in sort order.
///
/// Early termination: stops as soon as `k` visible entries are found.
pub(super) fn filtered_top_k(
    idx: &SortedIndexRef<'_>,
    k: u32,
    bounds: Option<WindowBounds>,
    is_live: LiveFilter<'_>,
) -> Vec<(u32, Vec<u8>)> {
    if k == 0 {
        return Vec::new();
    }

    let mut result = Vec::with_capacity((k as usize).min(1024));
    let mut rank = 0u32;

    idx.tree.for_each_in_order(|sort_key, pk| {
        if !entry_visible(idx.def, sort_key, pk, bounds.as_ref(), is_live) {
            return true;
        }
        rank += 1;
        result.push((rank, pk.to_vec()));
        rank < k
    });

    result
}

/// Filtered range: keep visible entries of `entries`, ranked among all visible
/// entries.
///
/// `entries` comes from [`OrderStatTree::range`], which is a strictly ordered
/// subsequence of `for_each_in_order` over unique `(sort_key, primary_key)`
/// pairs. Cursor-matching avoids building a full rank map and exits as soon as
/// the last candidate in `entries` is passed.
pub(super) fn filtered_range(
    idx: &SortedIndexRef<'_>,
    entries: &[(&[u8], &[u8])],
    bounds: Option<WindowBounds>,
    is_live: LiveFilter<'_>,
) -> Vec<(u32, Vec<u8>)> {
    if entries.is_empty() {
        return Vec::new();
    }

    let mut result = Vec::with_capacity(entries.len());
    let mut next = 0usize;
    let mut rank = 0u32;

    idx.tree.for_each_in_order(|sort_key, pk| {
        let matches_next = entries[next].1 == pk && entries[next].0 == sort_key;
        if entry_visible(idx.def, sort_key, pk, bounds.as_ref(), is_live) {
            rank += 1;
            if matches_next {
                result.push((rank, pk.to_vec()));
            }
        }
        if matches_next {
            next += 1;
            if next >= entries.len() {
                return false;
            }
        }
        true
    });

    result
}

/// Filtered count: count all visible entries in the tree.
pub(super) fn filtered_count(
    idx: &SortedIndexRef<'_>,
    bounds: Option<WindowBounds>,
    is_live: LiveFilter<'_>,
) -> u32 {
    let mut count = 0u32;
    idx.tree.for_each_in_order(|sort_key, pk| {
        if entry_visible(idx.def, sort_key, pk, bounds.as_ref(), is_live) {
            count += 1;
        }
        true
    });
    count
}

fn entry_visible(
    def: &SortedIndexDef,
    sort_key: &[u8],
    primary_key: &[u8],
    bounds: Option<&WindowBounds>,
    is_live: LiveFilter<'_>,
) -> bool {
    if let Some(b) = bounds
        && !entry_in_window(def, sort_key, b)
    {
        return false;
    }
    is_live.is_none_or(|live| live(primary_key))
}

/// `true` when the timestamp column of `sort_key` lies inside `bounds`.
///
/// Registration rejects a windowed index whose timestamp column is not a sort
/// column. A key without a decodable timestamp is outside every window.
fn entry_in_window(def: &SortedIndexDef, sort_key: &[u8], bounds: &WindowBounds) -> bool {
    def.encoder
        .column_value(sort_key, &def.window.timestamp_column)
        .and_then(|value| decode_column_timestamp(&value))
        .is_some_and(|ts| bounds.contains(ts))
}

#[cfg(test)]
#[path = "windowed_query_tests.rs"]
mod tests;
