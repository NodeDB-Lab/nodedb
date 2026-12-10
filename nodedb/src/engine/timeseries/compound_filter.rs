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
mod tests {
    use super::*;

    #[test]
    fn build_and_lookup() {
        // 10 rows, 2 tag columns: host (col 1) and region (col 2).
        let hosts: Vec<u32> = vec![0, 0, 1, 1, 0, 0, 1, 1, 0, 1]; // 0=web-1, 1=web-2
        let regions: Vec<u32> = vec![0, 0, 0, 1, 1, 0, 1, 0, 1, 1]; // 0=us-east, 1=eu-west

        let columns = vec![(1, hosts.as_slice()), (2, regions.as_slice())];
        let mut idx = CompoundTagIndex::build(&columns, 10).unwrap();

        // host=0 AND region=0 → rows [0, 1, 5]
        let key = vec![(1, 0), (2, 0)];
        let rows = idx.lookup(&key).unwrap();
        assert_eq!(rows, &[0, 1, 5]);

        // host=1 AND region=1 → rows [3, 6, 9]
        let key = vec![(1, 1), (2, 1)];
        let rows = idx.lookup(&key).unwrap();
        assert_eq!(rows, &[3, 6, 9]);
    }

    #[test]
    fn selectivity_check() {
        let hosts: Vec<u32> = (0..10_000).map(|i| (i % 100) as u32).collect();
        let regions: Vec<u32> = (0..10_000).map(|i| (i % 10) as u32).collect();

        let columns = vec![(1, hosts.as_slice()), (2, regions.as_slice())];
        let _idx = CompoundTagIndex::build(&columns, 10_000).unwrap();

        // Use 1000 hosts × 1000 regions = 1M combos. Each combo appears ~0.01 times
        // on average → most combos have 0 or 1 row → high selectivity.
        let hosts2: Vec<u32> = (0..10_000).map(|i| (i % 1000) as u32).collect();
        let regions2: Vec<u32> = (0..10_000).map(|i| (i % 1000) as u32).collect();
        let columns2 = vec![(1, hosts2.as_slice()), (2, regions2.as_slice())];
        let idx2 = CompoundTagIndex::build(&columns2, 10_000).unwrap();

        // (host=42, region=42): only row 42, 1042, 2042, ... = 10 rows.
        // 10/10000 = 0.1% < 1%.
        let key = vec![(1, 42), (2, 42)];
        assert!(idx2.should_use_compound(&key));
    }

    #[test]
    fn hot_combos_tracking() {
        let hosts: Vec<u32> = vec![0, 1, 0, 1];
        let columns = vec![(1, hosts.as_slice())];
        let mut idx = CompoundTagIndex::build(&columns, 4).unwrap();

        let key = vec![(1, 0)];
        idx.lookup(&key);
        idx.lookup(&key);
        idx.lookup(&key);

        let hot = idx.hot_combos(1);
        assert_eq!(hot.len(), 1);
        assert_eq!(hot[0].1, 3); // Queried 3 times.
    }

    #[test]
    fn nonexistent_key() {
        let hosts: Vec<u32> = vec![0, 1, 0, 1];
        let columns = vec![(1, hosts.as_slice())];
        let mut idx = CompoundTagIndex::build(&columns, 4).unwrap();

        let key = vec![(1, 99)]; // Doesn't exist.
        assert!(idx.lookup(&key).is_none());
    }

    #[test]
    fn build_rejects_mismatched_column_lengths() {
        let hosts: Vec<u32> = vec![0, 1, 0];
        let regions: Vec<u32> = vec![0, 1];
        let columns = vec![(1, hosts.as_slice()), (2, regions.as_slice())];

        assert!(matches!(
            CompoundTagIndex::build(&columns, 3),
            Err(crate::Error::BadRequest { .. })
        ));
        assert!(matches!(
            CompoundTagIndex::build(&columns, 2),
            Err(crate::Error::BadRequest { .. })
        ));
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn build_rejects_row_count_over_u32_max() {
        let err = CompoundTagIndex::build(&[], (u32::MAX as usize) + 1)
            .err()
            .expect("row_count > u32::MAX must fail");
        assert!(matches!(err, crate::Error::LimitExceeded { .. }));
    }

    #[test]
    fn lookup_bounds_query_stats_and_evicts_lowest_count() {
        let hosts: Vec<u32> = vec![0, 1];
        let columns = vec![(1, hosts.as_slice())];
        let mut idx = CompoundTagIndex::build(&columns, 2).unwrap();

        let hot_key = vec![(1, 0)];
        for _ in 0..10 {
            idx.lookup(&hot_key);
        }

        for i in 1..=(MAX_QUERY_STATS_ENTRIES as u32 + 50) {
            idx.lookup(&vec![(1, i)]);
        }

        assert_eq!(idx.query_stats.len(), MAX_QUERY_STATS_ENTRIES);
        // Hot key must survive cold-key eviction.
        assert_eq!(idx.query_stats.get(&hot_key), Some(&10));

        // Stats tracking remains active after eviction.
        let latest_key = vec![(1, MAX_QUERY_STATS_ENTRIES as u32 + 50)];
        assert_eq!(idx.query_stats.get(&latest_key), Some(&1));
    }
}
