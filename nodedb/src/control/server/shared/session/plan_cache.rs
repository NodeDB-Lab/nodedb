// SPDX-License-Identifier: BUSL-1.1

//! Per-session plan cache for prepared statements.
//!
//! Caches compiled `Vec<PhysicalTask>` per SQL string, keyed by
//! the SQL text hash. Each cached entry records the
//! [`DescriptorVersionSet`] the plan was built against; on
//! lookup the cache validates each `(descriptor_id, version)`
//! pair against a caller-supplied lookup and evicts the entry
//! on any mismatch. Unrelated DDLs no longer invalidate
//! unrelated cached plans.

use std::collections::{HashMap, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_cluster::DescriptorId;

use crate::control::planner::descriptor_set::{
    DescriptorStamp, DescriptorVersionSet, PolicyVersions,
};
use crate::control::server::response_shape::schema::OutputSchema;
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::{DatabaseId, TenantId};

/// Monotonic schema version counter retained for backwards
/// compatibility with metrics and tracing callers that still
/// snapshot "the schema version" as an opaque token. The plan
/// cache no longer keys on this value — see
/// [`PlanCache`] for the per-descriptor invalidation path.
pub struct SchemaVersion {
    version: AtomicU64,
}

impl SchemaVersion {
    pub fn new() -> Self {
        Self {
            version: AtomicU64::new(1),
        }
    }

    /// Get current schema version.
    pub fn current(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Bump the schema version. Called on CREATE/DROP/ALTER DDL.
    pub fn bump(&self) -> u64 {
        self.version.fetch_add(1, Ordering::AcqRel) + 1
    }
}

impl Default for SchemaVersion {
    fn default() -> Self {
        Self::new()
    }
}

/// Cached entry: compiled physical tasks and the descriptor
/// version set they were built against.
struct CachedEntry {
    tasks: Vec<PhysicalTask>,
    versions: DescriptorVersionSet,
    output_schema: OutputSchema,
}

/// Per-session LRU plan cache.
///
/// Keyed by SQL hash. Each entry records the
/// [`DescriptorVersionSet`] the plan was built against. On
/// lookup, the caller supplies a `current_version` closure that
/// maps each recorded descriptor id to its current version (or
/// `None` if the descriptor has been dropped). If any
/// `(id, version)` no longer matches, the entry is evicted and
/// the caller falls through to a fresh plan.
type PlanCacheKey = (DatabaseId, TenantId, u64);

pub struct PlanCache {
    entries: HashMap<PlanCacheKey, CachedEntry>,
    max_entries: usize,
    /// Insertion order for LRU eviction (oldest at front).
    order: VecDeque<PlanCacheKey>,
}

impl PlanCache {
    /// Create a new plan cache.
    pub fn new(max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            max_entries,
            order: VecDeque::new(),
        }
    }

    /// Look up cached physical tasks for the given SQL.
    ///
    /// On a hit returns the cached tasks, the
    /// `DescriptorVersionSet` they were built against, and the
    /// `OutputSchema` they were compiled with — the caller feeds
    /// the version set into
    /// `SharedState::acquire_plan_lease_scope` so cache hits
    /// and fresh plans share the same lease-acquisition path.
    ///
    /// Returns `None` if not cached, if any recorded descriptor
    /// version has bumped / been dropped, or if the tenant's
    /// permission-tree / RLS / redaction version has moved since
    /// the plan was built. Stale entries are evicted automatically.
    pub fn get<F>(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        sql: &str,
        current_version: F,
        policies: PolicyVersions,
    ) -> Option<(Vec<PhysicalTask>, DescriptorVersionSet, OutputSchema)>
    where
        F: Fn(&DescriptorId) -> Option<DescriptorStamp>,
    {
        let key = (database_id, tenant_id, hash_sql(sql));
        let entry = self.entries.get(&key)?;
        if entry.versions.all_fresh(&current_version, policies) {
            return Some((
                entry.tasks.clone(),
                entry.versions.clone(),
                entry.output_schema.clone(),
            ));
        }
        // Stale — evict.
        self.entries.remove(&key);
        self.order.retain(|k| *k != key);
        None
    }

    /// Store compiled physical tasks in the cache along with
    /// the descriptor version set and output schema they were
    /// built against.
    pub fn put(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        sql: &str,
        tasks: Vec<PhysicalTask>,
        versions: DescriptorVersionSet,
        output_schema: OutputSchema,
    ) {
        let key = (database_id, tenant_id, hash_sql(sql));
        let entry = CachedEntry {
            tasks,
            versions,
            output_schema,
        };

        if let std::collections::hash_map::Entry::Occupied(mut e) = self.entries.entry(key) {
            e.insert(entry);
            return;
        }

        // Evict oldest if at capacity.
        while self.entries.len() >= self.max_entries {
            if let Some(oldest_key) = self.order.pop_front() {
                self.entries.remove(&oldest_key);
            } else {
                break;
            }
        }

        self.entries.insert(key, entry);
        self.order.push_back(key);
    }

    /// Invalidate all entries (called on DISCARD ALL, session reset, etc.).
    pub fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }
}

fn hash_sql(sql: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    sql.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
#[path = "plan_cache_tests.rs"]
mod tests;
