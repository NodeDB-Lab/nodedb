// SPDX-License-Identifier: BUSL-1.1

//! Per-core, per-database weighted-LRU document cache for O(1) hot-key point lookups.
//!
//! Each Data Plane core owns one `DocCache`. It is `!Send` by design —
//! no cross-core sharing, no locking. Invalidated write-through on
//! PointPut/Delete/Update so reads never see stale data.
//!
//! Each entry is a row's newest version with its system-time ordinal. A read
//! at a cut uses the entry only when its ordinal is at or below the cut.
//!
//! ## Per-database sharding
//!
//! The cache is sharded by `database_id`. Each shard receives a capacity share
//! proportional to its `weight` (sourced from `database.quota.cache_weight`,
//! default 1). When the total entry count exceeds the global capacity, the
//! shard with the highest overshoot ratio (`current_entries / weight`) is
//! chosen for eviction. This prevents a high-traffic database from evicting
//! entries of a lower-traffic database below its proportional share.
//!
//! ## Lookup complexity
//!
//! - `get` / `put` / `invalidate`: O(1) — hashes directly to the shard.
//! - Eviction target selection: O(shards) — only during pressure (when total
//!   entries exceed capacity). Typical shard count is < 100.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};

use nodedb_types::StorageKey;

/// Composite cache key: `(database_id, tenant_id, collection, document_id)`.
///
/// Same `(tenant_id, collection, document_id)` in two different databases are
/// distinct entries.
#[derive(Eq, PartialEq, Hash, Clone)]
struct CacheKey {
    database_id: u64,
    tenant_id: u64,
    collection: String,
    document_id: String,
}

/// The current version of one row: the newest version the store holds.
struct CachedVersion {
    seq: u64,
    sys_from: i64,
    body: Vec<u8>,
}

/// Per-database LRU shard.
struct DatabaseShard {
    /// Each row's current version: its system-time ordinal and its body.
    entries: HashMap<CacheKey, CachedVersion>,
    /// FIFO queue of `(key, seq)`. Stale entries whose `seq` no longer matches
    /// the live entry in `entries` are skipped during eviction.
    order: VecDeque<(CacheKey, u64)>,
    next_seq: u64,
    tenant_counts: HashMap<u64, usize>,
    /// Relative weight from `database.quota.cache_weight`. Higher = larger fair share.
    weight: u32,
}

impl DatabaseShard {
    fn new(weight: u32) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            next_seq: 0,
            tenant_counts: HashMap::new(),
            weight: weight.max(1),
        }
    }

    /// Eviction pressure score: `current_entries * total_weight / weight`.
    /// Higher = more over-proportional → should be evicted from first.
    fn overshoot_score(&self, total_weight: u64) -> u64 {
        (self.entries.len() as u64)
            .saturating_mul(total_weight)
            .saturating_div(self.weight as u64)
    }

    /// Evict the oldest (FIFO) live entry from this shard. Returns `true` if
    /// an entry was removed.
    fn evict_one(&mut self) -> bool {
        while let Some((evicted, seq)) = self.order.pop_front() {
            if self.entries.get(&evicted).is_some_and(|v| v.seq == seq) {
                self.entries.remove(&evicted);
                if let Some(count) = self.tenant_counts.get_mut(&evicted.tenant_id) {
                    *count = count.saturating_sub(1);
                }
                return true;
            }
            // Key was invalidated or re-inserted with a newer sequence number.
        }
        false
    }
}

/// Bounded, database-sharded, weighted-LRU document cache.
///
/// Total capacity is shared across all database shards. Each shard's fair
/// share is proportional to its `cache_weight`. When the total exceeds
/// capacity, the shard most over its proportional allocation is evicted from.
pub struct DocCache {
    /// Per-database shards, keyed by `database_id`.
    shards: HashMap<u64, DatabaseShard>,

    /// Total number of cached documents across all shards.
    total: usize,

    /// Maximum total cached documents.
    capacity: usize,

    // -- Stats --
    //
    // `Cell` lets `get` take `&self` while still bumping counters, which
    // also means a single HashMap lookup on the hot path. The cache is
    // owned by one Data Plane core (`!Send`), so interior mutability is
    // safe — there is no cross-thread access.
    hits: Cell<u64>,
    misses: Cell<u64>,
}

impl DocCache {
    /// Create a new document cache with the given total capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            shards: HashMap::new(),
            total: 0,
            capacity,
            hits: Cell::new(0),
            misses: Cell::new(0),
        }
    }

    /// Update the relative cache weight for a database.
    ///
    /// Called by the quota catalog when `cache_weight` changes. Takes effect
    /// immediately for future eviction decisions. Does not retroactively evict
    /// entries from the re-weighted shard.
    pub fn set_database_weight(&mut self, database_id: u64, weight: u32) {
        self.shards
            .entry(database_id)
            .or_insert_with(|| DatabaseShard::new(weight))
            .weight = weight.max(1);
    }

    /// Look up a row's current body. Returns `Some(&[u8])` on hit.
    ///
    /// Single HashMap lookup on the hot path — counters are bumped via
    /// `Cell` so the borrow checker permits `&self` here.
    pub fn get(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) -> Option<&[u8]> {
        self.get_at(database_id, tenant_id, collection, document_id, None)
    }

    /// Look up the body of a row visible at system-time ordinal `cutoff`
    /// (`None` = current). The cache holds each row's newest version, so it
    /// answers a cut only when that version's `sys_from <= cutoff`. A newer
    /// cached version says nothing about the version visible below it, and
    /// the read is a miss.
    pub fn get_at(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
        cutoff: Option<i64>,
    ) -> Option<&[u8]> {
        self.get_entry_at(database_id, tenant_id, collection, document_id, cutoff)
            .map(|(_, body)| body)
    }

    /// Look up a row's current `sys_from` ordinal and body. Returns
    /// `Some((sys_from, &[u8]))` on hit.
    pub fn get_with_sys_from(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) -> Option<(i64, &[u8])> {
        self.get_entry_at(database_id, tenant_id, collection, document_id, None)
    }

    fn get_entry_at(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
        cutoff: Option<i64>,
    ) -> Option<(i64, &[u8])> {
        let key = Self::make_key(database_id, tenant_id, collection, document_id);
        match self
            .shards
            .get(&database_id)
            .and_then(|shard| shard.entries.get(&key))
            .filter(|v| cutoff.is_none_or(|cut| v.sys_from <= cut))
        {
            Some(v) => {
                self.hits.set(self.hits.get() + 1);
                Some((v.sys_from, v.body.as_slice()))
            }
            None => {
                self.misses.set(self.misses.get() + 1);
                None
            }
        }
    }

    /// Insert or update a row's current version in the cache
    /// (write-through). `sys_from` is the ordinal of the version `value`
    /// holds. The caller passes the newest version the store holds for the
    /// row, never an older one.
    pub fn put(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
        sys_from: i64,
        value: &[u8],
    ) {
        if self.capacity == 0 {
            return;
        }
        let key = Self::make_key(database_id, tenant_id, collection, document_id);

        // Ensure the shard exists (default weight = 1), and update in place
        // if the key is already present.
        if let Some(existing) = self
            .shards
            .entry(database_id)
            .or_insert_with(|| DatabaseShard::new(1))
            .entries
            .get_mut(&key)
        {
            existing.sys_from = sys_from;
            existing.body = value.to_vec();
            return;
        }

        // Evict while the cache is at capacity.  When the inserting shard is
        // above its weighted fair share, continue evicting beyond the single
        // "make room" eviction so that resident-set sizes converge toward the
        // weight ratio under sustained pressure.
        //
        // The extra evictions only fire when `total >= capacity` (i.e., the
        // cache is actually full) so the initial warm-up phase is unaffected.
        //
        // `hint_db_id` is passed to the eviction picker so that when two
        // shards have identical overshoot ratios, the inserting shard is
        // preferred — preventing a cold shard at its proportional share from
        // being displaced in favour of the hot inserting shard.
        if self.total >= self.capacity {
            loop {
                if !self.evict_from_highest_overshoot(database_id) {
                    break;
                }
                // After each eviction re-check whether the inserting shard is
                // still above its weighted fair share.
                let total_weight = self.total_weight();
                let fair_share = self
                    .shards
                    .get(&database_id)
                    .map(|s| {
                        (self.capacity as u64)
                            .saturating_mul(s.weight as u64)
                            .saturating_div(total_weight) as usize
                    })
                    .unwrap_or(0);
                let count = self
                    .shards
                    .get(&database_id)
                    .map(|s| s.entries.len())
                    .unwrap_or(0);
                if count <= fair_share {
                    break;
                }
            }
        }

        let shard = self
            .shards
            .entry(database_id)
            .or_insert_with(|| DatabaseShard::new(1));
        let seq = shard.next_seq;
        shard.next_seq = shard.next_seq.wrapping_add(1);
        shard.entries.insert(
            key.clone(),
            CachedVersion {
                seq,
                sys_from,
                body: value.to_vec(),
            },
        );
        shard.order.push_back((key, seq));
        *shard.tenant_counts.entry(tenant_id).or_insert(0) += 1;
        self.total += 1;
    }

    /// Remove a document from the cache (invalidation).
    ///
    /// Called on PointDelete and PointUpdate to prevent stale reads.
    /// Leaves the old `(key, seq)` tuple in `order`; eviction compares `seq`
    /// so a re-inserted entry with a newer sequence number is kept.
    pub fn invalidate(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) {
        let key = Self::make_key(database_id, tenant_id, collection, document_id);
        let removed = self
            .shards
            .get_mut(&database_id)
            .and_then(|shard| {
                shard.entries.remove(&key).map(|_| {
                    if let Some(count) = shard.tenant_counts.get_mut(&tenant_id) {
                        *count = count.saturating_sub(1);
                    }
                })
            })
            .is_some();
        if removed {
            self.total = self.total.saturating_sub(1);
        }
    }

    /// Evict all cache entries belonging to a single `(database_id, tenant_id, collection)`.
    pub fn evict_collection(&mut self, database_id: u64, tenant_id: u64, collection: &str) {
        let shard = match self.shards.get_mut(&database_id) {
            Some(s) => s,
            None => return,
        };
        let before = shard.entries.len();
        shard
            .entries
            .retain(|k, _| !(k.tenant_id == tenant_id && k.collection == collection));
        let after = shard.entries.len();
        let removed = before.saturating_sub(after);
        shard
            .order
            .retain(|(k, _)| !(k.tenant_id == tenant_id && k.collection == collection));
        if removed > 0 {
            if let Some(count) = shard.tenant_counts.get_mut(&tenant_id) {
                *count = count.saturating_sub(removed);
            }
            self.total = self.total.saturating_sub(removed);
        }
    }

    /// Evict all cache entries belonging to a specific tenant within a database.
    pub fn evict_tenant(&mut self, database_id: u64, tenant_id: u64) {
        let shard = match self.shards.get_mut(&database_id) {
            Some(s) => s,
            None => return,
        };
        let before = shard.entries.len();
        shard.entries.retain(|k, _| k.tenant_id != tenant_id);
        shard.order.retain(|(k, _)| k.tenant_id != tenant_id);
        shard.tenant_counts.remove(&tenant_id);
        let removed = before.saturating_sub(shard.entries.len());
        self.total = self.total.saturating_sub(removed);
    }

    /// Cache hit rate (0.0–1.0). Returns 0.0 if no lookups yet.
    pub fn hit_rate(&self) -> f64 {
        let hits = self.hits.get();
        let total = hits + self.misses.get();
        if total == 0 {
            0.0
        } else {
            hits as f64 / total as f64
        }
    }

    /// Total cached documents across all database shards.
    pub fn len(&self) -> usize {
        self.total
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// Total lookup count (hits + misses).
    pub fn total_lookups(&self) -> u64 {
        self.hits.get() + self.misses.get()
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    fn make_key(
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) -> CacheKey {
        CacheKey {
            database_id,
            tenant_id,
            collection: collection.to_string(),
            document_id: document_id.to_string(),
        }
    }

    /// Sum of all shard weights.
    fn total_weight(&self) -> u64 {
        self.shards
            .values()
            .map(|s| s.weight as u64)
            .sum::<u64>()
            .max(1)
    }

    /// Evict one entry from the shard with the highest overshoot ratio.
    ///
    /// Among shards with equal overshoot ratios, `hint_db_id` (the inserting
    /// shard) is preferred so that a cold shard at its proportional share is
    /// never displaced in favour of the hot inserting shard.
    ///
    /// Returns `false` if all shards are empty.
    fn evict_from_highest_overshoot(&mut self, hint_db_id: u64) -> bool {
        let total_weight = self.total_weight();
        let db_id = self
            .shards
            .iter()
            .filter(|(_, s)| !s.entries.is_empty())
            .max_by_key(|(id, s)| {
                let score = s.overshoot_score(total_weight);
                // Prefer the inserting shard on ties so equal-ratio cold shards
                // are not evicted in its place.
                let is_hint = u8::from(**id == hint_db_id);
                (score, is_hint)
            })
            .map(|(&id, _)| id);
        match db_id {
            Some(id) => {
                let removed = self
                    .shards
                    .get_mut(&id)
                    .is_some_and(DatabaseShard::evict_one);
                if removed {
                    self.total = self.total.saturating_sub(1);
                }
                removed
            }
            None => false,
        }
    }
}

#[cfg(test)]
#[path = "doc_cache_tests.rs"]
mod tests;
