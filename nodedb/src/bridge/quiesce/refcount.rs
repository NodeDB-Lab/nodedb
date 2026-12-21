// SPDX-License-Identifier: BUSL-1.1

//! Scan refcount + `ScanGuard` RAII wrapper.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

/// Per-collection quiesce state.
#[derive(Debug, Default)]
pub(super) struct CollectionState {
    /// Number of scans currently open against this collection.
    pub(super) open_scans: usize,
    /// Ids of the drain holds on this collection. New scans and CREATE stay
    /// blocked until every hold is released. Each hold releases only its own
    /// id, so a release never frees another holder.
    pub(super) drain_holders: BTreeSet<u64>,
}

/// Why `try_start_scan` refused a new scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStartError {
    /// The collection is being hard-deleted. The caller should surface
    /// `NodeDbError::collection_draining` to the client.
    Draining,
}

impl std::fmt::Display for ScanStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Draining => f.write_str("collection is draining"),
        }
    }
}

impl std::error::Error for ScanStartError {}

/// Shared, mutex-guarded registry of scan counts and drain state.
///
/// Wrapped in [`Arc`] by callers (both scan handlers and the purge
/// handler hold a clone). Calls happen at scan open/close and at purge
/// time — not per-row — so mutex contention is negligible.
#[derive(Debug, Default)]
pub struct CollectionQuiesce {
    pub(super) inner: Mutex<Inner>,
    /// Woken whenever a scan count decrements. `drain::wait_until_drained`
    /// awaits this and re-checks until count is 0.
    pub(super) notify: Notify,
}

#[derive(Debug, Default)]
pub(super) struct Inner {
    pub(super) states: HashMap<(u64, u64, String), CollectionState>,
    /// Id the next drain hold receives.
    pub(super) next_hold_id: u64,
    /// The hold each `_system.pending_reclaim` row owns. It outlives the
    /// operation that took it and is released once the row is removed.
    pub(super) reclaim_holds: HashMap<super::hold::ReclaimOwner, u64>,
}

impl CollectionQuiesce {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Acquire a scan permit for `(tenant_id, collection)`. Returns
    /// `Err(ScanStartError::Draining)` if a drain is in progress;
    /// otherwise returns a [`ScanGuard`] that decrements on drop.
    pub fn try_start_scan(
        self: &Arc<Self>,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Result<ScanGuard, ScanStartError> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let entry = inner
            .states
            .entry((database_id, tenant_id, collection.to_string()))
            .or_default();
        if !entry.drain_holders.is_empty() {
            return Err(ScanStartError::Draining);
        }
        entry.open_scans += 1;
        Ok(ScanGuard {
            registry: Arc::clone(self),
            database_id,
            tenant_id,
            collection: collection.to_string(),
            released: false,
        })
    }

    /// Current open-scan count. For tests / metrics.
    pub fn open_scans(&self, database_id: u64, tenant_id: u64, collection: &str) -> usize {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .states
            .get(&(database_id, tenant_id, collection.to_string()))
            .map_or(0, |s| s.open_scans)
    }

    /// Whether a drain is currently in progress for this collection.
    pub fn is_draining(&self, database_id: u64, tenant_id: u64, collection: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .states
            .get(&(database_id, tenant_id, collection.to_string()))
            .is_some_and(|s| !s.drain_holders.is_empty())
    }

    pub(super) fn release_scan(&self, database_id: u64, tenant_id: u64, collection: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(state) = inner
            .states
            .get_mut(&(database_id, tenant_id, collection.to_string()))
        {
            debug_assert!(state.open_scans > 0, "release without matching acquire");
            state.open_scans = state.open_scans.saturating_sub(1);
        }
        drop(inner);
        self.notify.notify_waiters();
    }
}

/// RAII guard representing one open scan. Drop releases the refcount
/// and notifies any in-progress drain.
#[must_use = "ScanGuard must be held for the lifetime of the scan"]
pub struct ScanGuard {
    registry: Arc<CollectionQuiesce>,
    database_id: u64,
    tenant_id: u64,
    collection: String,
    released: bool,
}

impl ScanGuard {
    /// Explicit release. Equivalent to `drop(guard)`; useful when the
    /// guard has been moved into a struct whose Drop order is uncertain.
    pub fn release(mut self) {
        self.released = true;
        self.registry
            .release_scan(self.database_id, self.tenant_id, &self.collection);
    }
}

impl Drop for ScanGuard {
    fn drop(&mut self) {
        if !self.released {
            self.registry
                .release_scan(self.database_id, self.tenant_id, &self.collection);
        }
    }
}

impl std::fmt::Debug for ScanGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanGuard")
            .field("database_id", &self.database_id)
            .field("tenant_id", &self.tenant_id)
            .field("collection", &self.collection)
            .field("released", &self.released)
            .finish()
    }
}

#[cfg(test)]
#[path = "refcount_tests.rs"]
mod tests;
