// SPDX-License-Identifier: BUSL-1.1

//! Gateway-level plan cache, keyed on SQL text hash + placeholder types hash
//! + `GatewayVersionSet`.
//!
//! Unlike the per-session `SessionPlanCache` (which caches compiled
//! `Vec<PhysicalTask>` per SQL text for a single connection), the
//! `PlanCache` lives on `SharedState` and is shared across all sessions.
//! It is invalidated precisely on DDL — only entries whose
//! `GatewayVersionSet` references the changed descriptor are evicted.
//!
//! # Capacity
//!
//! Fixed at 1024 entries by default (see `DEFAULT_CAPACITY`). On overflow
//! the least-recently-used entry is evicted together with its side-cache
//! `SqlKey` (if no remaining entry shares that key).

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_physical::physical_plan::PhysicalPlan;

use super::version_set::GatewayVersionSet;

/// Default maximum number of cached plans.
pub const DEFAULT_CAPACITY: usize = 1024;

/// Cache key: tenant + database + SQL hash + placeholder-type hash +
/// RLS policy version + role-set hash + descriptor version set.
///
/// Two callers share a plan only when tenant, database, RLS policy version,
/// and role set all match — and only when RLS does not inline `$auth.*`
/// literals into the compiled plan (see [`can_reuse_plan_cache`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlanCacheKey {
    /// Tenant the plan was built for.
    pub tenant_id: u64,
    /// Database the plan was built for.
    pub database_id: u64,
    /// FNV-1a hash of the SQL text.
    pub sql_text_hash: u64,
    /// Hash of the placeholder type list (0 if no placeholders).
    pub placeholder_types_hash: u64,
    /// Tenant RLS policy version observed when the plan was built.
    pub rls_policy_version: u64,
    /// Order-independent FNV-1a hash of the caller's role set (0 when empty).
    pub role_set_hash: u64,
    /// Descriptor versions the plan was built against.
    pub version_set: GatewayVersionSet,
}

impl PlanCacheKey {
    fn sql_key(&self) -> SqlKey {
        SqlKey {
            tenant_id: self.tenant_id,
            database_id: self.database_id,
            sql_text_hash: self.sql_text_hash,
            placeholder_types_hash: self.placeholder_types_hash,
            rls_policy_version: self.rls_policy_version,
            role_set_hash: self.role_set_hash,
        }
    }
}

/// Compact key for the version-set side cache:
/// `(tenant_id, database_id, sql_text_hash, placeholder_types_hash, rls_policy_version, role_set_hash)`.
///
/// Used by `lookup_version_set` / `insert_version_set` to bridge the gap between
/// "we have SQL text" (at the start of `execute_sql`) and "we have a
/// `DescriptorVersionSet`" (after planning). Scoping by tenant, database,
/// RLS policy version, and role set keeps callers under distinct security
/// contexts from overwriting each other's side-cache entries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SqlKey {
    pub tenant_id: u64,
    pub database_id: u64,
    pub sql_text_hash: u64,
    pub placeholder_types_hash: u64,
    pub rls_policy_version: u64,
    pub role_set_hash: u64,
}

/// An entry in the plan cache.
struct CacheEntry {
    key: PlanCacheKey,
    plan: std::sync::Arc<PhysicalPlan>,
}

/// Thread-safe, bounded plan cache.
///
/// `get` is O(n) in the number of entries with matching SQL/placeholder hash.
/// In practice caches are small (≤1024) and DDL evictions keep them lean.
///
/// ## Two-phase lookup (Gap 5 fix)
///
/// SQL text alone is not enough to build a full `PlanCacheKey` — we need the
/// `GatewayVersionSet`, which requires knowing which collections are touched by
/// the plan. The side cache (`version_set_index`) stores the mapping
/// `(sql_hash, ph_hash) → GatewayVersionSet` so `execute_sql` can perform a
/// two-phase lookup:
///
/// 1. Look up the version set by SQL key.
/// 2. Verify the stored version set is still current (DDL may have bumped it).
/// 3. If current, use it to build the full `PlanCacheKey` and do the plan lookup.
/// 4. On DDL invalidation, also remove the version-set side-cache entry so the
///    next call falls through to re-planning.
pub struct PlanCache {
    inner: Mutex<PlanCacheInner>,
    /// Total number of cache hits since this cache was created.
    hit_count: AtomicU64,
    /// Total number of cache misses (`get` calls that returned `None`)
    /// since this cache was created. Paired with `hit_count` to render
    /// the `gateway_plan_cache_hit_ratio` gauge.
    miss_count: AtomicU64,
}

struct PlanCacheInner {
    entries: VecDeque<CacheEntry>,
    capacity: usize,
    /// Side cache: `(tenant_id, database_id, sql_hash, ph_hash)` → last-known
    /// `GatewayVersionSet`.
    ///
    /// Bounded strictly by `capacity` and kept synchronized with `entries` on
    /// LRU eviction, DDL invalidation, and `clear`.
    version_set_index: HashMap<SqlKey, GatewayVersionSet>,
    /// LRU ordering of keys in `version_set_index` (front = oldest, back = MRU).
    version_set_order: VecDeque<SqlKey>,
}

impl PlanCacheInner {
    fn touch_version_set_order(&mut self, sql_key: &SqlKey) {
        if let Some(pos) = self.version_set_order.iter().position(|k| k == sql_key)
            && let Some(key) = self.version_set_order.remove(pos)
        {
            self.version_set_order.push_back(key);
        }
    }

    fn remove_version_set(&mut self, sql_key: &SqlKey) {
        self.version_set_index.remove(sql_key);
        self.version_set_order.retain(|k| k != sql_key);
    }

    fn has_plan_for_sql_key(&self, sql_key: &SqlKey) -> bool {
        self.entries.iter().any(|e| &e.key.sql_key() == sql_key)
    }
}

impl PlanCache {
    /// Create a new cache with the given capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(PlanCacheInner {
                entries: VecDeque::with_capacity(capacity.min(256)),
                capacity,
                version_set_index: HashMap::new(),
                version_set_order: VecDeque::with_capacity(capacity.min(256)),
            }),
            hit_count: AtomicU64::new(0),
            miss_count: AtomicU64::new(0),
        }
    }

    /// Create a cache with `DEFAULT_CAPACITY`.
    pub fn default_capacity() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }

    /// Look up a plan by key. Returns `Some(Arc<PhysicalPlan>)` on a hit.
    pub fn get(&self, key: &PlanCacheKey) -> Option<std::sync::Arc<PhysicalPlan>> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let result = if let Some(pos) = inner.entries.iter().position(|e| &e.key == key)
            && let Some(entry) = inner.entries.remove(pos)
        {
            let plan = std::sync::Arc::clone(&entry.plan);
            let sql_key = entry.key.sql_key();
            inner.entries.push_back(entry);
            inner.touch_version_set_order(&sql_key);
            Some(plan)
        } else {
            None
        };
        if result.is_some() {
            self.hit_count.fetch_add(1, Ordering::Relaxed);
        } else {
            self.miss_count.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Total number of cache hits since this cache was created.
    pub fn cache_hit_count(&self) -> u64 {
        self.hit_count.load(Ordering::Relaxed)
    }

    /// Total number of cache misses since this cache was created.
    pub fn cache_miss_count(&self) -> u64 {
        self.miss_count.load(Ordering::Relaxed)
    }

    /// Cache hit ratio in `[0.0, 1.0]`. Returns `0.0` when the cache
    /// has never been consulted so scrapes never see a NaN sample.
    pub fn hit_ratio(&self) -> f64 {
        let h = self.hit_count.load(Ordering::Relaxed);
        let m = self.miss_count.load(Ordering::Relaxed);
        let total = h + m;
        if total == 0 {
            0.0
        } else {
            h as f64 / total as f64
        }
    }

    /// Insert a plan. On capacity overflow, the least-recently-used entry is
    /// evicted together with its side-cache `SqlKey` (when no remaining plan
    /// shares that `SqlKey`).
    pub fn insert(&self, key: PlanCacheKey, plan: std::sync::Arc<PhysicalPlan>) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if inner.capacity == 0 {
            return;
        }
        // Remove any existing entry with the same key first.
        inner.entries.retain(|e| e.key != key);
        while inner.entries.len() >= inner.capacity
            && let Some(evicted) = inner.entries.pop_front()
        {
            let evicted_sql = evicted.key.sql_key();
            if !inner.has_plan_for_sql_key(&evicted_sql) {
                inner.remove_version_set(&evicted_sql);
            }
        }
        let sql_key = key.sql_key();
        inner.entries.push_back(CacheEntry { key, plan });
        inner.touch_version_set_order(&sql_key);
    }

    /// Evict all plan entries whose `version_set` references `name` at any
    /// version other than `new_version`. Also removes the corresponding
    /// version-set side-cache entries so the next `execute_sql` call re-plans
    /// against the new descriptor rather than hitting a stale two-phase lookup.
    pub fn invalidate_descriptor(
        &self,
        name: &str,
        new_stamp: crate::control::planner::descriptor_set::DescriptorStamp,
    ) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());

        // Collect SQL keys whose stored version set references the changed
        // descriptor so we can evict them from the side cache too.
        let stale_sql_keys: Vec<SqlKey> = inner
            .version_set_index
            .iter()
            .filter(|(_, vs)| vs.contains_collection(name) && !vs.matches(name, new_stamp))
            .map(|(k, _)| k.clone())
            .collect();
        for sk in &stale_sql_keys {
            inner.remove_version_set(sk);
        }

        inner.entries.retain(|e| {
            // Keep entries that don't touch this descriptor at all.
            if !e.key.version_set.contains_collection(name) {
                return true;
            }
            // Keep entries whose stamp is already current.
            e.key.version_set.matches(name, new_stamp)
        });
    }

    /// Evict every entry. A change that no version set names, such as a
    /// dropped user-defined CRS a plan resolved, makes any plan stale.
    pub fn clear(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.version_set_index.clear();
        inner.version_set_order.clear();
        inner.entries.clear();
    }

    /// Look up the most recently stored `GatewayVersionSet` for a SQL key.
    ///
    /// Used by `execute_sql` for the two-phase cache lookup: check the side
    /// cache first to recover the version set, then verify it is still current
    /// before doing the full `PlanCacheKey` lookup.
    pub fn lookup_version_set(&self, sql_key: &SqlKey) -> Option<GatewayVersionSet> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let vs = inner.version_set_index.get(sql_key).cloned()?;
        inner.touch_version_set_order(sql_key);
        Some(vs)
    }

    /// Store a `GatewayVersionSet` for a SQL key.
    ///
    /// Called by `execute_sql` after a cache miss so the next call can do the
    /// two-phase lookup without re-planning.
    pub fn insert_version_set(&self, sql_key: SqlKey, version_set: GatewayVersionSet) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if inner.capacity == 0 {
            return;
        }
        if let Some(existing) = inner.version_set_index.get_mut(&sql_key) {
            *existing = version_set;
            inner.touch_version_set_order(&sql_key);
            return;
        }
        while inner.version_set_index.len() >= inner.capacity {
            // Prune the oldest side-cache entry without a live cached plan first,
            // falling back to the least-recently-used side-cache key so hot SQL
            // keys remain intact.
            let evict = inner
                .version_set_order
                .iter()
                .find(|sk| !inner.has_plan_for_sql_key(sk))
                .or_else(|| inner.version_set_order.front())
                .cloned();
            match evict {
                Some(sk) => inner.remove_version_set(&sk),
                None => break,
            }
        }
        inner.version_set_index.insert(sql_key.clone(), version_set);
        inner.version_set_order.push_back(sql_key);
    }

    /// Number of cached plans.
    pub fn len(&self) -> usize {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Helper: FNV-1a 64-bit hash for SQL text.
pub fn hash_sql(sql: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in sql.as_bytes() {
        h ^= *byte as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Helper: hash a slice of placeholder type names.
pub fn hash_placeholder_types(types: &[&str]) -> u64 {
    if types.is_empty() {
        return 0;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for ty in types {
        for byte in ty.as_bytes() {
            h ^= *byte as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        // Separate types with a sentinel byte.
        h ^= 0xFF;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Order-independent FNV-1a 64-bit hash for a caller's role set.
///
/// Sorts and deduplicates role names so equivalent role sets (`["a", "b"]` and
/// `["b", "a"]`) share one hash while distinct role sets produce distinct keys.
pub fn hash_role_set(roles: &[&str]) -> u64 {
    if roles.is_empty() {
        return 0;
    }
    let mut sorted: Vec<&str> = roles.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for role in sorted {
        for byte in role.as_bytes() {
            h ^= *byte as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xFF;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Whether a compiled plan may be reused across executions via `PlanCache`.
///
/// When RLS policies are active on the database (`has_rls_policies`),
/// plan-time RLS substitution inlines `$auth.*` literal values (such as
/// `tenant_key`, `org_id`, or `id`) directly into physical `ScanFilter`s.
/// Reusing such a plan across requests could leak one actor's `$auth.*`
/// literals into another actor's execution, so cache reuse is disabled while
/// policies are present. `rls_policy_version` in [`PlanCacheKey`] / [`SqlKey`]
/// separately isolates pre-policy and post-policy entries if policies are
/// later created and dropped.
pub fn can_reuse_plan_cache(has_rls_policies: bool) -> bool {
    !has_rls_policies
}

#[cfg(test)]
#[path = "plan_cache_tests.rs"]
mod tests;
