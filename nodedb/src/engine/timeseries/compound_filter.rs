// SPDX-License-Identifier: BUSL-1.1

//! Compound tag filter optimization with inverted index for hot tag combinations.
//!
//! For queries like `WHERE host = 'web-1' AND region = 'us-east'`, the current
//! approach is bitmap AND of two symbol bitmap indexes. This works but scans
//! all bitmaps.
//!
//! This module adds an inverted index for frequently-queried tag combinations:
//! `(tag_value_combo) → [row_ids]`. When a compound filter matches < 1% of rows,
//! the inverted index is faster than bitmap AND.
//!
//! Hot combos are auto-detected from query patterns.

use std::collections::HashMap;

/// Maximum distinct compound keys retained in `query_stats`.
pub const MAX_QUERY_STATS_ENTRIES: usize = 16_384;

/// A compound tag key: sorted vector of (column_index, symbol_id) pairs.
pub type CompoundKey = Vec<(usize, u32)>;

/// Inverted index for compound tag combinations.
///
/// Maps compound keys to sorted vectors of matching row indices.
pub struct CompoundTagIndex {
    /// `compound_key → sorted row indices`.
    index: HashMap<CompoundKey, Vec<u32>>,
    /// Total row count in the indexed partition.
    row_count: u32,
    /// Query frequency tracker: `compound_key → hit_count`.
    query_stats: HashMap<CompoundKey, u64>,
}

impl CompoundTagIndex {
    pub fn new(row_count: u32) -> Self {
        Self {
            index: HashMap::new(),
            row_count,
            query_stats: HashMap::new(),
        }
    }

    /// Build a compound index from multiple symbol columns.
    ///
    /// `columns` is `[(column_index, &[u32])]` — each entry is a symbol column
    /// with its schema index and the u32 symbol IDs for all rows.
    ///
    /// Returns an error if `row_count > u32::MAX` or any column's slice length
    /// differs from `row_count`.
    pub fn build(columns: &[(usize, &[u32])], row_count: usize) -> crate::Result<Self> {
        let row_count_u32 = u32::try_from(row_count).map_err(|_| crate::Error::LimitExceeded {
            limit_name: "compound_tag_index_rows",
            value: row_count as u64,
            max: u32::MAX as u64,
        })?;
        for &(col_idx, values) in columns {
            if values.len() != row_count {
                return Err(crate::Error::BadRequest {
                    detail: format!(
                        "compound tag column {col_idx} length {} does not match row_count {row_count}",
                        values.len()
                    ),
                });
            }
        }

        let mut index: HashMap<CompoundKey, Vec<u32>> = HashMap::new();

        for row in 0..row_count {
            let key: CompoundKey = columns
                .iter()
                .map(|&(col_idx, values)| (col_idx, values[row]))
                .collect();

            index.entry(key).or_default().push(row as u32);
        }

        Ok(Self {
            index,
            row_count: row_count_u32,
            query_stats: HashMap::new(),
        })
    }

    /// Look up rows matching a compound key.
    ///
    /// Returns `Some(row_indices)` if the compound key is indexed,
    /// `None` if not (caller should fall back to bitmap AND).
    pub fn lookup(&mut self, key: &CompoundKey) -> Option<&[u32]> {
        if let Some(count) = self.query_stats.get_mut(key) {
            *count = count.saturating_add(1);
        } else {
            if self.query_stats.len() >= MAX_QUERY_STATS_ENTRIES
                && let Some(evict_key) = self
                    .query_stats
                    .iter()
                    .min_by_key(|(_, count)| *count)
                    .map(|(k, _)| k.clone())
            {
                self.query_stats.remove(&evict_key);
            }
            self.query_stats.insert(key.clone(), 1);
        }

        self.index.get(key).map(|v| v.as_slice())
    }

    /// Check if using the compound index is worthwhile for this key.
    ///
    /// Returns true if the compound key matches < 1% of rows
    /// (high selectivity — inverted index is faster than bitmap scan).
    pub fn should_use_compound(&self, key: &CompoundKey) -> bool {
        if self.row_count == 0 {
            return false;
        }
        match self.index.get(key) {
            Some(rows) => {
                let selectivity = rows.len() as f64 / self.row_count as f64;
                selectivity < 0.01 // < 1% of rows
            }
            None => false, // Key not indexed → fall back.
        }
    }

    /// Get the top N most frequently queried compound keys.
    pub fn hot_combos(&self, n: usize) -> Vec<(CompoundKey, u64)> {
        let mut combos: Vec<(CompoundKey, u64)> = self
            .query_stats
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect();
        combos.sort_by_key(|c| std::cmp::Reverse(c.1));
        combos.truncate(n);
        combos
    }

    /// Number of distinct compound keys indexed.
    pub fn key_count(&self) -> usize {
        self.index.len()
    }

    /// Total rows indexed.
    pub fn total_rows(&self) -> u32 {
        self.row_count
    }
}

#[cfg(test)]
#[path = "compound_filter_tests.rs"]
mod tests;
