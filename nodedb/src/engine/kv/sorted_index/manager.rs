// SPDX-License-Identifier: BUSL-1.1

//! SortedIndexManager: manages all sorted indexes for a KV engine core.
//!
//! Each sorted index is identified by `(tenant_id, collection, index_name)`.
//! The manager handles:
//! - Registration and dropping of sorted indexes
//! - Auto-maintenance on KV PUT/DELETE (updating sort keys in the tree)
//! - Query dispatch (rank, top_k, range, count)
//! - Rebuild from existing KV data (backfill)

use std::collections::{BTreeSet, HashMap};

use super::index::SortedIndex;
use super::key::SortKeyEncoder;
use super::window::WindowConfig;

/// Definition of a sorted index (metadata).
#[derive(Debug, Clone)]
pub struct SortedIndexDef {
    /// Index name (e.g., "lb_global").
    pub name: String,
    /// Collection this index covers.
    pub collection: String,
    /// Column used as the primary key in the sorted index (e.g., "player_id").
    pub key_column: String,
    /// Sort key encoder (columns + directions).
    pub encoder: SortKeyEncoder,
    /// Time-window configuration (optional).
    pub window: WindowConfig,
}

/// Manages all sorted indexes on a single TPC core.
///
/// Key: `(tenant_hash, index_name)` where tenant_hash is the same hash
/// used by KvEngine to scope tables by tenant+collection.
#[derive(Debug)]
pub struct SortedIndexManager {
    /// All sorted indexes. Key: `"{tenant_id}:{index_name}"`.
    pub(super) indexes: HashMap<String, SortedIndex>,
    /// Reverse map: collection table key → the index keys built over it. Used
    /// to find which sorted indexes to update on PUT/DELETE.
    ///
    /// A set, not a list: an index key appearing twice would make every PUT do
    /// its work twice and would export the same index twice into a checkpoint,
    /// which restore then reinstates twice. Nothing here can detect that after
    /// the fact, so the collection cannot hold the duplicate in the first
    /// place. `BTreeSet` also fixes iteration order, which the checkpoint
    /// export walks — a `HashSet` would reorder a collection's indexes between
    /// generations for no reason.
    pub(super) collection_indexes: HashMap<u64, BTreeSet<String>>,
}

impl SortedIndexManager {
    pub fn new() -> Self {
        Self {
            indexes: HashMap::new(),
            collection_indexes: HashMap::new(),
        }
    }

    /// Register a sorted index, rebuilding it from `existing_entries`. Returns
    /// the number of entries backfilled.
    ///
    /// `existing_entries` is an iterator of `(primary_key_bytes, value_bytes)`
    /// pairs from the KV hash table, used to populate the index from existing
    /// data.
    ///
    /// Registering a name that already exists REPLACES it — the previous tree
    /// and its binding are dropped first (via [`Self::drop`]) and the index is
    /// rebuilt from the rows handed in. It is not an error, deliberately:
    ///
    /// * WAL replay legitimately re-applies a `kv_register_sorted_index` record
    ///   over a registration a checkpoint already restored, and the call site
    ///   there consumes a backfill count, not a `Result` — making this an error
    ///   would either fail replay or need replay to special-case it.
    /// * Rejecting a duplicate `CREATE SORTED INDEX` is the catalog's job, and
    ///   the index registry already owns that record; a second gate here would
    ///   be a second source of truth for the same rule.
    ///
    /// Dropping first is also what makes re-registering under a DIFFERENT
    /// collection correct: without it the old collection keeps a binding to
    /// this index, and its next PUT would splice rows from the wrong collection
    /// into the rebuilt tree.
    pub fn register(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        def: SortedIndexDef,
        existing_entries: impl Iterator<Item = (Vec<u8>, Vec<u8>)>,
    ) -> u32 {
        self.drop(database_id, tenant_id, &def.name);

        let idx_key = index_key(database_id, tenant_id, &def.name);
        let tbl_key =
            super::super::engine_helpers::table_key(database_id, tenant_id, &def.collection);

        let (index, backfilled) = SortedIndex::build(def, existing_entries);

        self.collection_indexes
            .entry(tbl_key)
            .or_default()
            .insert(idx_key.clone());

        self.indexes.insert(idx_key, index);
        backfilled
    }

    /// Drop every sorted index belonging to `(tenant_id, collection)`.
    /// Returns the number of indexes removed.
    pub fn purge_collection(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> usize {
        let tbl_key = super::super::engine_helpers::table_key(database_id, tenant_id, collection);
        let idx_keys = self.collection_indexes.remove(&tbl_key).unwrap_or_default();
        let mut removed = 0;
        for idx_key in &idx_keys {
            if self.indexes.remove(idx_key).is_some() {
                removed += 1;
            }
        }
        removed
    }

    /// Empty every sorted index belonging to `(tenant_id, collection)` and
    /// keep each registration. A TRUNCATE removes the rows, never the
    /// indexes: a later write files into them, and a rolled-back TRUNCATE
    /// refills them as it reinstates each row. Returns the number of
    /// indexes emptied.
    pub fn clear_collection(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> usize {
        let tbl_key = super::super::engine_helpers::table_key(database_id, tenant_id, collection);
        let Some(idx_keys) = self.collection_indexes.get(&tbl_key) else {
            return 0;
        };
        let mut cleared = 0;
        for idx_key in idx_keys {
            if let Some(idx) = self.indexes.get_mut(idx_key) {
                idx.tree = super::tree::OrderStatTree::new();
                cleared += 1;
            }
        }
        cleared
    }

    /// Drop a sorted index. Returns `true` if it existed.
    pub fn drop(&mut self, database_id: u64, tenant_id: u64, index_name: &str) -> bool {
        let idx_key = index_key(database_id, tenant_id, index_name);

        let Some(idx) = self.indexes.remove(&idx_key) else {
            return false;
        };

        let tbl_key =
            super::super::engine_helpers::table_key(database_id, tenant_id, &idx.def.collection);
        if let Some(bound) = self.collection_indexes.get_mut(&tbl_key) {
            bound.remove(&idx_key);
        }

        true
    }

    /// Called on every KV PUT. Re-keys `primary_key` in every sorted index on
    /// this collection.
    ///
    /// `document` is the stored value decoded as a typed `nodedb_types::Value`,
    /// `None` when it does not decode. A value whose sort column is missing or
    /// NULL leaves the index.
    pub fn on_put_value(
        &mut self,
        table_key: u64,
        primary_key: &[u8],
        document: Option<&nodedb_types::Value>,
    ) {
        let Some(idx_keys) = self.collection_indexes.get(&table_key) else {
            return;
        };

        for idx_key in idx_keys {
            let Some(idx) = self.indexes.get_mut(idx_key) else {
                continue;
            };
            match document.and_then(|doc| idx.def.encoder.key_for_value(doc)) {
                Some(sort_key) => {
                    idx.tree.insert(sort_key, primary_key.to_vec());
                }
                None => {
                    idx.tree.remove(primary_key);
                }
            }
        }
    }

    /// Test helper: re-keys `primary_key` from a JSON document.
    #[cfg(test)]
    pub fn on_put(
        &mut self,
        table_key: u64,
        primary_key: &[u8],
        document: Option<&serde_json::Value>,
    ) {
        let Some(idx_keys) = self.collection_indexes.get(&table_key) else {
            return;
        };

        for idx_key in idx_keys {
            let Some(idx) = self.indexes.get_mut(idx_key) else {
                continue;
            };
            match document.and_then(|doc| idx.def.encoder.key_for_document(doc)) {
                Some(sort_key) => {
                    idx.tree.insert(sort_key, primary_key.to_vec());
                }
                None => {
                    idx.tree.remove(primary_key);
                }
            }
        }
    }

    /// Called on every KV DELETE. Removes entries from all sorted indexes.
    pub fn on_delete(&mut self, table_key: u64, primary_key: &[u8]) {
        let Some(idx_keys) = self.collection_indexes.get(&table_key) else {
            return;
        };

        // Clone keys to avoid borrow conflict with self.indexes.
        let idx_keys: Vec<String> = idx_keys.iter().cloned().collect();
        for idx_key in &idx_keys {
            if let Some(idx) = self.indexes.get_mut(idx_key) {
                idx.tree.remove(primary_key);
            }
        }
    }

    /// Check if any sorted indexes exist for a table key.
    pub fn has_indexes(&self, table_key: u64) -> bool {
        self.collection_indexes
            .get(&table_key)
            .is_some_and(|v| !v.is_empty())
    }

    // ── Query methods ──────────────────────────────────────────────────

    /// Get the 1-based rank of a primary key in a sorted index.
    ///
    /// For windowed indexes, only entries within the current window are counted.
    pub fn rank(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        primary_key: &[u8],
        now_ms: u64,
    ) -> Option<u32> {
        self.get_index(database_id, tenant_id, index_name)?
            .rank(primary_key, now_ms)
    }

    /// Get the top K entries from a sorted index.
    ///
    /// Returns `(rank, primary_key)` pairs.
    pub fn top_k(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        k: u32,
        now_ms: u64,
    ) -> Option<Vec<(u32, Vec<u8>)>> {
        Some(
            self.get_index(database_id, tenant_id, index_name)?
                .top_k(k, now_ms),
        )
    }

    /// Get entries in a score range from a sorted index. See
    /// [`SortedIndex::range`] for what the bounds hold.
    ///
    /// Returns `(rank, primary_key)` pairs.
    pub fn range(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        score_min: Option<&[u8]>,
        score_max: Option<&[u8]>,
        now_ms: u64,
    ) -> Option<Vec<(u32, Vec<u8>)>> {
        Some(
            self.get_index(database_id, tenant_id, index_name)?
                .range(score_min, score_max, now_ms),
        )
    }

    /// Get the total count of entries in a sorted index.
    pub fn count(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        now_ms: u64,
    ) -> Option<u32> {
        Some(
            self.get_index(database_id, tenant_id, index_name)?
                .count(now_ms),
        )
    }

    /// Get the sort key for a primary key in a sorted index (ZSCORE equivalent).
    pub fn score(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
        primary_key: &[u8],
    ) -> Option<Vec<u8>> {
        self.get_index(database_id, tenant_id, index_name)?
            .score(primary_key)
    }

    /// Get the index definition.
    pub fn get_def(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
    ) -> Option<&SortedIndexDef> {
        Some(self.get_index(database_id, tenant_id, index_name)?.def())
    }

    pub(in crate::engine::kv) fn get_index(
        &self,
        database_id: u64,
        tenant_id: u64,
        index_name: &str,
    ) -> Option<&SortedIndex> {
        let idx_key = index_key(database_id, tenant_id, index_name);
        self.indexes.get(&idx_key)
    }
}

impl Default for SortedIndexManager {
    fn default() -> Self {
        Self::new()
    }
}

// ── Helpers ────────────────────────────────────────────────────────────

pub(super) fn index_key(database_id: u64, tenant_id: u64, index_name: &str) -> String {
    format!("{database_id}:{tenant_id}:{index_name}")
}

#[cfg(test)]
#[path = "manager_tests.rs"]
mod tests;
