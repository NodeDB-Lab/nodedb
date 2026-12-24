// SPDX-License-Identifier: BUSL-1.1

//! KvEngine methods for sorted index lifecycle and query.
//!
//! Extends `KvEngine` with:
//! - `register_sorted_index_at()` / `drop_sorted_index()` — DDL
//! - `sorted_index_rank()` / `sorted_index_top_k()` / etc. — query
//!
//! Write-time maintenance is NOT here. `KvEngine::put` / `delete` /
//! `atomic_put` / `tick_expiry` reach `SortedIndexManager::on_put` /
//! `on_delete` directly, alongside the secondary-index update they already do
//! from the same field extraction — one entry point per write path, so there is
//! no second place to edit that turns out to be called by nothing.

use super::engine::KvEngine;
use super::engine_helpers::table_key;
use super::hash_table::KvHashTable;
use super::sorted_index::SortedIndex;
use super::sorted_index::manager::SortedIndexDef;

/// Parameters for [`KvEngine::sorted_index_range`].
#[derive(Debug, Clone, Copy)]
pub struct SortedIndexRangeParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub index_name: &'a str,
    pub score_min: Option<&'a [u8]>,
    pub score_max: Option<&'a [u8]>,
    pub now_ms: u64,
}

impl KvEngine {
    /// [`register_sorted_index_at`](Self::register_sorted_index_at) at the
    /// wall clock.
    #[cfg(test)]
    pub fn register_sorted_index(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        def: SortedIndexDef,
    ) -> Result<u32, super::engine::KvIdentityConflict> {
        self.register_sorted_index_at(database_id, tenant_id, collection, def, super::current_ms())
    }

    /// Register a new sorted index with backfill from existing KV data.
    ///
    /// Scans the hash table for the rows live at `now_ms`, extracts sort key
    /// columns, and populates the order-statistic tree. Returns backfill count.
    pub fn register_sorted_index_at(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        def: SortedIndexDef,
        now_ms: u64,
    ) -> Result<u32, super::engine::KvIdentityConflict> {
        let tkey = table_key(database_id, tenant_id, collection);

        // Name the collection even when it holds no rows yet: the checkpoint
        // writer recovers a collection's identity from these reverse maps, and
        // an unnamed collection gets no checkpoint file — which would drop this
        // registration from the checkpoint while WAL truncation deleted the
        // record that carries it.
        self.register_table_identity(tkey, database_id, tenant_id, collection)?;

        let entries = self.collection_rows(database_id, tenant_id, collection, now_ms);
        Ok(self
            .sorted_indexes
            .register(database_id, tenant_id, def, entries.into_iter()))
    }

    /// Every live `(key, value)` row of one collection, the rows a sorted
    /// index is built from. Empty when the collection holds no rows.
    pub fn collection_rows(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        now_ms: u64,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return Vec::new();
        }
        self.tables
            .get(&tkey)
            .map(|t| {
                let (entries, _) = t.scan(0, usize::MAX, now_ms, None);
                entries
                    .into_iter()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Drop a sorted index. Returns `true` if it existed.
    pub fn drop_sorted_index(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
    ) -> bool {
        self.sorted_indexes.drop(database_id, tenant_id, index_name)
    }

    /// Check if any sorted indexes exist for this tenant/collection.
    pub fn has_sorted_indexes(&self, database_id: u64, tenant_id: u64, collection: &str) -> bool {
        let tkey = table_key(database_id, tenant_id, collection);
        self.table_identity_matches(tkey, database_id, tenant_id, collection)
            && self.sorted_indexes.has_indexes(tkey)
    }

    // ── Query methods ──────────────────────────────────────────────────

    /// Resolve the index and its backing hash table when that table currently
    /// holds any TTL-bearing entries. Persistent collections return `None` for
    /// the table so queries stay on the O(log N) / O(1) order-statistic path.
    fn sorted_index_with_ttl_table(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
    ) -> Option<(&SortedIndex, Option<&KvHashTable>)> {
        let index = self
            .sorted_indexes
            .get_index(database_id, tenant_id, index_name)?;
        let collection = &index.def().collection;
        let tkey = table_key(database_id, tenant_id, collection);
        let ttl_table = self
            .tables
            .get(&tkey)
            .filter(|_| self.table_identity_matches(tkey, database_id, tenant_id, collection))
            .filter(|t| t.has_ttl_entries());
        Some((index, ttl_table))
    }

    pub fn sorted_index_rank(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        primary_key: &[u8],
        now_ms: u64,
    ) -> Option<u32> {
        let (index, ttl_table) =
            self.sorted_index_with_ttl_table(database_id, tenant_id, index_name)?;
        match ttl_table {
            Some(table) => {
                let is_live = |pk: &[u8]| table.is_live(pk, now_ms);
                index.rank_filtered(primary_key, now_ms, Some(&is_live))
            }
            None => index.rank_filtered(primary_key, now_ms, None),
        }
    }

    pub fn sorted_index_top_k(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        k: u32,
        now_ms: u64,
    ) -> Option<Vec<(u32, Vec<u8>)>> {
        let (index, ttl_table) =
            self.sorted_index_with_ttl_table(database_id, tenant_id, index_name)?;
        Some(match ttl_table {
            Some(table) => {
                let is_live = |pk: &[u8]| table.is_live(pk, now_ms);
                index.top_k_filtered(k, now_ms, Some(&is_live))
            }
            None => index.top_k_filtered(k, now_ms, None),
        })
    }

    pub fn sorted_index_range(
        &self,
        params: SortedIndexRangeParams<'_>,
    ) -> Option<Vec<(u32, Vec<u8>)>> {
        let SortedIndexRangeParams {
            database_id,
            tenant_id,
            index_name,
            score_min,
            score_max,
            now_ms,
        } = params;
        let (index, ttl_table) =
            self.sorted_index_with_ttl_table(database_id, tenant_id, index_name)?;
        Some(match ttl_table {
            Some(table) => {
                let is_live = |pk: &[u8]| table.is_live(pk, now_ms);
                index.range_filtered(score_min, score_max, now_ms, Some(&is_live))
            }
            None => index.range_filtered(score_min, score_max, now_ms, None),
        })
    }

    pub fn sorted_index_count(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        now_ms: u64,
    ) -> Option<u32> {
        let (index, ttl_table) =
            self.sorted_index_with_ttl_table(database_id, tenant_id, index_name)?;
        Some(match ttl_table {
            Some(table) => {
                let is_live = |pk: &[u8]| table.is_live(pk, now_ms);
                index.count_filtered(now_ms, Some(&is_live))
            }
            None => index.count_filtered(now_ms, None),
        })
    }

    pub fn sorted_index_score(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        primary_key: &[u8],
        now_ms: u64,
    ) -> Option<Vec<u8>> {
        let (index, ttl_table) =
            self.sorted_index_with_ttl_table(database_id, tenant_id, index_name)?;
        match ttl_table {
            Some(table) => {
                let is_live = |pk: &[u8]| table.is_live(pk, now_ms);
                index.score_filtered(primary_key, Some(&is_live))
            }
            None => index.score_filtered(primary_key, None),
        }
    }

    pub fn sorted_index_def(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
    ) -> Option<&SortedIndexDef> {
        self.sorted_indexes
            .get_def(database_id, tenant_id, index_name)
    }
}

#[cfg(test)]
#[path = "engine_sorted_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "engine_sorted_ttl_tests.rs"]
mod ttl_tests;
