// SPDX-License-Identifier: BUSL-1.1

//! One sorted index: its definition, its order-statistic tree, and the reads
//! it answers.
//!
//! The manager holds one of these per registered index. A transaction builds
//! a private one from the collection's base rows with its staged writes
//! folded in. Both answer through the same methods, so a read inside a
//! transaction ranks, counts and windows exactly like an autocommit read.

use super::manager::SortedIndexDef;
use super::tree::OrderStatTree;
use super::windowed_query::{self, SortedIndexRef};

/// Whether the row under a primary key is live at the read.
pub(in crate::engine::kv) type LiveCheck<'a> = &'a dyn Fn(&[u8]) -> bool;

/// A sorted index: definition plus tree.
pub struct SortedIndex {
    pub(super) def: SortedIndexDef,
    pub(super) tree: OrderStatTree,
}

impl std::fmt::Debug for SortedIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SortedIndex")
            .field("name", &self.def.name)
            .field("collection", &self.def.collection)
            .field("count", &self.tree.count())
            .finish()
    }
}

impl SortedIndex {
    /// Build an index over `rows`, `(primary_key_bytes, value_bytes)` pairs.
    ///
    /// A row whose sort column is missing or NULL is left out. Returns the index and the
    /// number of rows it holds.
    pub fn build(
        def: SortedIndexDef,
        rows: impl Iterator<Item = (Vec<u8>, Vec<u8>)>,
    ) -> (Self, u32) {
        let mut tree = OrderStatTree::new();
        let mut indexed = 0u32;
        for (pk_bytes, value_bytes) in rows {
            if let Some(sort_key) = extract_sort_key_from_value(&def, &value_bytes) {
                tree.insert(sort_key, pk_bytes);
                indexed += 1;
            }
        }
        (Self { def, tree }, indexed)
    }

    /// The definition this index was built from.
    pub fn def(&self) -> &SortedIndexDef {
        &self.def
    }

    fn index_ref(&self) -> SortedIndexRef<'_> {
        SortedIndexRef {
            def: &self.def,
            tree: &self.tree,
        }
    }

    /// Resolve optional window bounds for `now_ms`. Returns `Err(())` when
    /// the index is windowed and `now_ms` has no active window bounds.
    fn active_bounds(&self, now_ms: u64) -> Result<Option<super::window::WindowBounds>, ()> {
        if self.def.window.is_unwindowed() {
            Ok(None)
        } else {
            self.def.window.bounds(now_ms).ok_or(()).map(Some)
        }
    }

    /// The 1-based rank of `primary_key`.
    ///
    /// A windowed index counts only the entries inside the current window.
    pub fn rank(&self, primary_key: &[u8], now_ms: u64) -> Option<u32> {
        self.rank_filtered(primary_key, now_ms, None)
    }

    /// [`rank`](Self::rank) with an optional live-key predicate so expired-but-
    /// unreaped KV entries are excluded from ranks.
    pub(in crate::engine::kv) fn rank_filtered(
        &self,
        primary_key: &[u8],
        now_ms: u64,
        is_live: Option<LiveCheck<'_>>,
    ) -> Option<u32> {
        if self.def.window.is_unwindowed() && is_live.is_none() {
            return self.tree.rank(primary_key);
        }
        let bounds = self.active_bounds(now_ms).ok()?;
        windowed_query::filtered_rank(&self.index_ref(), primary_key, bounds, is_live)
    }

    /// The top `k` entries as `(rank, primary_key)` pairs.
    pub fn top_k(&self, k: u32, now_ms: u64) -> Vec<(u32, Vec<u8>)> {
        self.top_k_filtered(k, now_ms, None)
    }

    /// [`top_k`](Self::top_k) with an optional live-key predicate.
    pub(in crate::engine::kv) fn top_k_filtered(
        &self,
        k: u32,
        now_ms: u64,
        is_live: Option<LiveCheck<'_>>,
    ) -> Vec<(u32, Vec<u8>)> {
        if self.def.window.is_unwindowed() && is_live.is_none() {
            return self
                .tree
                .top_k(k)
                .into_iter()
                .enumerate()
                .map(|(i, (_, pk))| (i as u32 + 1, pk.to_vec()))
                .collect();
        }
        let Ok(bounds) = self.active_bounds(now_ms) else {
            return Vec::new();
        };
        windowed_query::filtered_top_k(&self.index_ref(), k, bounds, is_live)
    }

    /// The entries in a score range as `(rank, primary_key)` pairs.
    ///
    /// `score_min` and `score_max` are [`value`](super::value) encodings of
    /// the index's LEADING sort column, not encoded tree keys. The caller names a score. Only the index's own
    /// encoder knows the framing and direction that turn it into a bound the
    /// tree compares against.
    pub fn range(
        &self,
        score_min: Option<&[u8]>,
        score_max: Option<&[u8]>,
        now_ms: u64,
    ) -> Vec<(u32, Vec<u8>)> {
        self.range_filtered(score_min, score_max, now_ms, None)
    }

    /// [`range`](Self::range) with an optional live-key predicate.
    pub(in crate::engine::kv) fn range_filtered(
        &self,
        score_min: Option<&[u8]>,
        score_max: Option<&[u8]>,
        now_ms: u64,
        is_live: Option<LiveCheck<'_>>,
    ) -> Vec<(u32, Vec<u8>)> {
        let (lower, upper) = self
            .def
            .encoder
            .first_column_range_bounds(score_min, score_max);
        let entries = self.tree.range(lower.as_deref(), upper.as_deref());

        if self.def.window.is_unwindowed() && is_live.is_none() {
            return entries
                .into_iter()
                .filter_map(|(_, pk)| {
                    let rank = self.tree.rank(pk)?;
                    Some((rank, pk.to_vec()))
                })
                .collect();
        }
        let Ok(bounds) = self.active_bounds(now_ms) else {
            return Vec::new();
        };
        windowed_query::filtered_range(&self.index_ref(), &entries, bounds, is_live)
    }

    /// The number of entries, inside the current window for a windowed index.
    pub fn count(&self, now_ms: u64) -> u32 {
        self.count_filtered(now_ms, None)
    }

    /// [`count`](Self::count) with an optional live-key predicate.
    pub(in crate::engine::kv) fn count_filtered(
        &self,
        now_ms: u64,
        is_live: Option<LiveCheck<'_>>,
    ) -> u32 {
        if self.def.window.is_unwindowed() && is_live.is_none() {
            return self.tree.count();
        }
        let Ok(bounds) = self.active_bounds(now_ms) else {
            return 0;
        };
        windowed_query::filtered_count(&self.index_ref(), bounds, is_live)
    }

    /// The sort key of `primary_key` (ZSCORE equivalent).
    pub fn score(&self, primary_key: &[u8]) -> Option<Vec<u8>> {
        self.score_filtered(primary_key, None)
    }

    /// [`score`](Self::score) with an optional live-key predicate.
    pub(in crate::engine::kv) fn score_filtered(
        &self,
        primary_key: &[u8],
        is_live: Option<LiveCheck<'_>>,
    ) -> Option<Vec<u8>> {
        if is_live.is_some_and(|live| !live(primary_key)) {
            return None;
        }
        self.tree.get_sort_key(primary_key).map(|s| s.to_vec())
    }
}

/// The sort key of a MessagePack-encoded KV value. `None` when the value is
/// not an object, or a sort column is missing or NULL.
pub(super) fn extract_sort_key_from_value(
    def: &SortedIndexDef,
    value_bytes: &[u8],
) -> Option<Vec<u8>> {
    let doc = crate::engine::kv::engine_helpers::decode_document_value(value_bytes)?;
    def.encoder.key_for_value(&doc)
}

#[cfg(test)]
#[path = "index_tests.rs"]
mod tests;
