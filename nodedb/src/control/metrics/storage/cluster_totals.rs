// SPDX-License-Identifier: BUSL-1.1

//! The cluster-wide stored-byte totals, read lock-free by admission.
//!
//! The aggregator publishes one immutable snapshot per round. A reader loads
//! the current snapshot with one atomic pointer read and never blocks the
//! publisher. A node with no peers publishes here too, so every reader has
//! one source.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arc_swap::ArcSwap;
use nodedb_types::{DatabaseId, TenantId};

use super::shares::{TenantTotals, database_totals, tenant_totals};

/// One published round of cluster totals.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterTotalsSnapshot {
    /// Stored bytes per `(database, tenant)`.
    pub by_database_tenant: TenantTotals,
    /// Stored bytes per database.
    pub by_database: HashMap<DatabaseId, u64>,
    /// Stored bytes per tenant, over every database.
    pub by_tenant: HashMap<TenantId, u64>,
}

impl ClusterTotalsSnapshot {
    /// The snapshot of `totals`, with its roll-ups.
    pub fn from_totals(totals: TenantTotals) -> Self {
        Self {
            by_database: database_totals(&totals),
            by_tenant: tenant_totals(&totals),
            by_database_tenant: totals,
        }
    }
}

/// The latest cluster totals and whether one complete round has published.
#[derive(Debug)]
pub struct ClusterStorageTotals {
    snapshot: ArcSwap<ClusterTotalsSnapshot>,
    has_total: AtomicBool,
}

impl Default for ClusterStorageTotals {
    fn default() -> Self {
        Self {
            snapshot: ArcSwap::from_pointee(ClusterTotalsSnapshot::default()),
            has_total: AtomicBool::new(false),
        }
    }
}

impl ClusterStorageTotals {
    /// Whether a round with a report from every active member has published.
    /// Admission trusts the totals only once this holds.
    pub fn has_total(&self) -> bool {
        self.has_total.load(Ordering::Acquire)
    }

    /// The cluster's stored bytes of `tenant_id` in `database_id`.
    pub fn bytes(&self, database_id: DatabaseId, tenant_id: TenantId) -> u64 {
        self.snapshot
            .load()
            .by_database_tenant
            .get(&(database_id, tenant_id))
            .copied()
            .unwrap_or(0)
    }

    /// The cluster's stored bytes of `database_id`, over every tenant.
    pub fn database_bytes(&self, database_id: DatabaseId) -> u64 {
        self.snapshot
            .load()
            .by_database
            .get(&database_id)
            .copied()
            .unwrap_or(0)
    }

    /// The cluster's stored bytes of `tenant_id`, over every database.
    pub fn tenant_bytes(&self, tenant_id: TenantId) -> u64 {
        self.snapshot
            .load()
            .by_tenant
            .get(&tenant_id)
            .copied()
            .unwrap_or(0)
    }

    /// The latest snapshot.
    pub fn snapshot(&self) -> Arc<ClusterTotalsSnapshot> {
        self.snapshot.load_full()
    }

    /// Replace the totals with `totals`. `complete` marks a round with a
    /// report from every active member, and the first one sets
    /// [`Self::has_total`]. Returns the snapshot it replaces.
    pub fn publish(&self, totals: TenantTotals, complete: bool) -> Arc<ClusterTotalsSnapshot> {
        let prior = self
            .snapshot
            .swap(Arc::new(ClusterTotalsSnapshot::from_totals(totals)));
        if complete {
            self.has_total.store(true, Ordering::Release);
        }
        prior
    }
}

#[cfg(test)]
#[path = "cluster_totals_tests.rs"]
mod tests;
