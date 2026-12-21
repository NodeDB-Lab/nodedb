// SPDX-License-Identifier: BUSL-1.1

//! Per-database and per-tenant connection semaphore registries.
//!
//! The registry lazily creates a `tokio::sync::Semaphore` for each database
//! (keyed by `DatabaseId`) and each tenant within a database
//! (keyed by `(DatabaseId, TenantId)`) on first quota configuration.
//! Semaphore capacity comes from the `max_connections` field of the matching
//! `QuotaRecord`; zero means "no cap", and the entry stays only while live
//! connections still hold permits.
//!
//! Cap changes resize the semaphore in place. The `Arc<Semaphore>` a live
//! permit holds is never replaced, so the live count stays exact.
//!
//! All operations take a read lock on the fast path (admission) and a short
//! write lock when a cap changes.
//!
//! ## Lock-poisoning policy
//!
//! The `RwLock`-guarded maps store `Arc<Semaphore>` handles. Map updates
//! are single insertions; they cannot leave a partially-constructed
//! invariant if a different thread panics. We therefore recover poisoned
//! locks via `unwrap_or_else(|p| p.into_inner())` rather than propagate
//! the poison — keeping admission live across an unrelated panic is
//! strictly better than failing every future connection until restart.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, RwLock};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tracing::debug;

use nodedb_types::{DatabaseId, TenantId};

/// Reason a connection was rejected at admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionError {
    /// The target database has exhausted its `max_connections` quota.
    DatabaseCapExhausted { db: DatabaseId, limit: u32 },
    /// The tenant has exhausted its `max_connections` quota within the database.
    TenantCapExhausted {
        db: DatabaseId,
        tenant: TenantId,
        limit: u32,
    },
}

impl std::fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DatabaseCapExhausted { db, limit } => {
                write!(
                    f,
                    "database {db:?} has reached its maximum connection limit ({limit})"
                )
            }
            Self::TenantCapExhausted { db, tenant, limit } => {
                write!(
                    f,
                    "tenant {tenant:?} in database {db:?} has reached its maximum \
                     connection limit ({limit})"
                )
            }
        }
    }
}

impl std::error::Error for AdmissionError {}

/// Permits a cap configures. An uncapped scope holds `Semaphore::MAX_PERMITS`.
fn capacity_of(limit: Option<u32>) -> usize {
    match limit {
        Some(limit) => limit as usize,
        None => Semaphore::MAX_PERMITS,
    }
}

/// Entry in a connection-limit map, shared by the database and tenant layers.
///
/// The `Arc<Semaphore>` outlives every cap change, so permits taken under an
/// older cap still count against the new one.
struct LimitEntry {
    semaphore: Arc<Semaphore>,
    /// Configured cap. `None` means uncapped but still counted.
    limit: Option<u32>,
    /// Permits owed back to a shrink that could not complete immediately.
    /// The mutex serializes shrink settlement with permit acquisition so no
    /// reader acquires a freed permit before outstanding debt absorbs it.
    pending_shrink: Mutex<u32>,
}

impl LimitEntry {
    fn new(limit: Option<u32>) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(capacity_of(limit))),
            limit,
            pending_shrink: Mutex::new(0),
        }
    }

    /// Move the semaphore to `limit` without replacing it.
    ///
    /// Lowering a cap below the live count cannot evict connections. The
    /// excess becomes `pending_shrink` and takes effect as they close.
    fn resize(&mut self, limit: Option<u32>) {
        // `&mut self` is exclusive here (held under the map's write lock), so
        // `get_mut` avoids locking.
        let owed = std::mem::replace(
            self.pending_shrink
                .get_mut()
                .unwrap_or_else(|p| p.into_inner()),
            0,
        ) as usize;
        let current = capacity_of(self.limit).saturating_add(owed);
        let target = capacity_of(limit);
        if target > current {
            self.semaphore.add_permits(target - current);
        } else {
            let amount = current - target;
            let forgot = self.semaphore.forget_permits(amount);
            let remaining = u32::try_from(amount - forgot).unwrap_or(u32::MAX);
            *self
                .pending_shrink
                .get_mut()
                .unwrap_or_else(|p| p.into_inner()) = remaining;
        }
        self.limit = limit;
    }

    /// Absorb outstanding shrink debt and acquire one permit atomically with
    /// respect to other acquirers on this entry.
    fn settle_and_try_acquire(&self) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        let mut owed = self
            .pending_shrink
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if *owed > 0 {
            let forgot = self.semaphore.forget_permits(*owed as usize);
            *owed = owed.saturating_sub(u32::try_from(forgot).unwrap_or(u32::MAX));
            if *owed > 0 {
                return Err(TryAcquireError::NoPermits);
            }
        }
        self.semaphore.clone().try_acquire_owned()
    }

    /// Permits held by live connections, cap or no cap.
    fn live(&self) -> u32 {
        let owed = *self
            .pending_shrink
            .lock()
            .unwrap_or_else(|p| p.into_inner()) as usize;
        let total = capacity_of(self.limit).saturating_add(owed);
        let live = total.saturating_sub(self.semaphore.available_permits());
        u32::try_from(live).unwrap_or(u32::MAX)
    }
}

/// Apply `limit` to `key` in place. `limit = 0` drops the cap.
fn set_limit<K: Eq + Hash>(map: &mut HashMap<K, LimitEntry>, key: K, limit: u32) {
    if limit == 0 {
        clear_limit(map, &key);
        return;
    }
    match map.get_mut(&key) {
        Some(entry) => entry.resize(Some(limit)),
        None => {
            map.insert(key, LimitEntry::new(Some(limit)));
        }
    }
}

/// Drop the cap for `key`. The entry survives while a live permit holds its
/// semaphore; the write lock excludes readers, so `strong_count` is exact.
fn clear_limit<K: Eq + Hash>(map: &mut HashMap<K, LimitEntry>, key: &K) {
    let idle = map
        .get(key)
        .is_some_and(|entry| Arc::strong_count(&entry.semaphore) == 1);
    if idle {
        map.remove(key);
    } else if let Some(entry) = map.get_mut(key) {
        entry.resize(None);
    }
}

/// Registry of per-database and per-tenant connection semaphores.
///
/// Created once at server startup and shared (via `Arc`) with every
/// `Listener` instance. `set_database_limit` / `set_tenant_limit` resize an
/// existing scope in place, so a quota change never resets the live count.
pub struct AdmissionRegistry {
    db_semaphores: RwLock<HashMap<DatabaseId, LimitEntry>>,
    tenant_semaphores: RwLock<HashMap<(DatabaseId, TenantId), LimitEntry>>,
}

impl AdmissionRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self {
            db_semaphores: RwLock::new(HashMap::new()),
            tenant_semaphores: RwLock::new(HashMap::new()),
        }
    }

    // ── Quota setters ─────────────────────────────────────────────────────────

    /// Configure the maximum connections for a database.
    ///
    /// `limit = 0` removes the cap; live connections stay counted.
    pub fn set_database_limit(&self, db: DatabaseId, limit: u32) {
        let mut map = self
            .db_semaphores
            .write()
            .unwrap_or_else(|p| p.into_inner());
        set_limit(&mut map, db, limit);
    }

    /// Configure the maximum connections for a tenant within a database.
    ///
    /// `limit = 0` removes the cap; live connections stay counted.
    pub fn set_tenant_limit(&self, db: DatabaseId, tenant: TenantId, limit: u32) {
        let mut map = self
            .tenant_semaphores
            .write()
            .unwrap_or_else(|p| p.into_inner());
        set_limit(&mut map, (db, tenant), limit);
    }

    /// Remove every connection entry of a dropped database, tenants included.
    /// A dropped scope is never re-capped, so live permits keep no entry alive.
    pub fn clear_database_scope(&self, db: DatabaseId) {
        {
            let mut map = self
                .db_semaphores
                .write()
                .unwrap_or_else(|p| p.into_inner());
            map.remove(&db);
        }
        let mut map = self
            .tenant_semaphores
            .write()
            .unwrap_or_else(|p| p.into_inner());
        map.retain(|(entry_db, _), _| *entry_db != db);
    }

    /// Remove a dropped tenant's connection entries in every database.
    /// A dropped scope is never re-capped, so live permits keep no entry alive.
    pub fn clear_tenant_scope(&self, tenant: TenantId) {
        let mut map = self
            .tenant_semaphores
            .write()
            .unwrap_or_else(|p| p.into_inner());
        map.retain(|(_, entry_tenant), _| *entry_tenant != tenant);
    }

    // ── Live counts ───────────────────────────────────────────────────────────

    /// Connections holding a database permit. `None` when the database has no
    /// entry.
    pub fn database_live_connections(&self, db: DatabaseId) -> Option<u32> {
        let map = self.db_semaphores.read().unwrap_or_else(|p| p.into_inner());
        map.get(&db).map(LimitEntry::live)
    }

    /// Connections holding a tenant permit. `None` when the tenant has no
    /// entry.
    pub fn tenant_live_connections(&self, db: DatabaseId, tenant: TenantId) -> Option<u32> {
        let map = self
            .tenant_semaphores
            .read()
            .unwrap_or_else(|p| p.into_inner());
        map.get(&(db, tenant)).map(LimitEntry::live)
    }

    // ── Admission ─────────────────────────────────────────────────────────────

    /// Attempt to acquire a database-level permit for a new connection.
    ///
    /// Returns `Ok(Some(permit))` if an entry exists and a slot was acquired,
    /// `Ok(None)` if the database has no entry, or `Err(AdmissionError)` if the
    /// database is at capacity.
    pub fn try_acquire_database(
        &self,
        db: DatabaseId,
    ) -> Result<Option<OwnedSemaphorePermit>, AdmissionError> {
        let map = self.db_semaphores.read().unwrap_or_else(|p| p.into_inner());
        let permit = try_acquire_entry(map.get(&db), |limit| {
            AdmissionError::DatabaseCapExhausted { db, limit }
        })?;
        if permit.is_some() {
            debug!(db = ?db, "database admission permit acquired");
        }
        Ok(permit)
    }

    /// Attempt to acquire a tenant-level permit for a new connection.
    ///
    /// Returns `Ok(Some(permit))` if an entry exists and a slot was acquired,
    /// `Ok(None)` if the tenant has no entry, or `Err(AdmissionError)` if the
    /// tenant is at capacity.
    pub fn try_acquire_tenant(
        &self,
        db: DatabaseId,
        tenant: TenantId,
    ) -> Result<Option<OwnedSemaphorePermit>, AdmissionError> {
        let map = self
            .tenant_semaphores
            .read()
            .unwrap_or_else(|p| p.into_inner());
        let permit = try_acquire_entry(map.get(&(db, tenant)), |limit| {
            AdmissionError::TenantCapExhausted { db, tenant, limit }
        })?;
        if permit.is_some() {
            debug!(db = ?db, tenant = ?tenant, "tenant admission permit acquired");
        }
        Ok(permit)
    }
}

/// Shared acquire path for a single `LimitEntry`. `on_exhausted` builds the
/// scope-specific error from the configured cap.
fn try_acquire_entry(
    entry: Option<&LimitEntry>,
    on_exhausted: impl FnOnce(u32) -> AdmissionError,
) -> Result<Option<OwnedSemaphorePermit>, AdmissionError> {
    let Some(entry) = entry else {
        return Ok(None); // No entry configured.
    };
    entry
        .settle_and_try_acquire()
        .map(Some)
        .or_else(|err| match err {
            TryAcquireError::NoPermits => match entry.limit {
                Some(limit) => Err(on_exhausted(limit)),
                // An uncapped entry holds `Semaphore::MAX_PERMITS`.
                None => Ok(None),
            },
            // Semaphore was closed (registry teardown) — treat as no-limit.
            TryAcquireError::Closed => Ok(None),
        })
}

impl Default for AdmissionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for AdmissionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let db_count = self.db_semaphores.read().map(|m| m.len()).unwrap_or(0);
        let tenant_count = self.tenant_semaphores.read().map(|m| m.len()).unwrap_or(0);
        f.debug_struct("AdmissionRegistry")
            .field("db_entries", &db_count)
            .field("tenant_entries", &tenant_count)
            .finish()
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
