// SPDX-License-Identifier: BUSL-1.1

//! Per-tenant execution spill byte accounting and quota enforcement (`SQLSTATE 54000`).
//!
//! Data Plane threads hold an `Arc<SpillQuotaTracker>` cloned from boot without crossing into
//! Tokio. `SpillLease` caches the tenant's `Arc<AtomicU64>` so hot-path charges and releases
//! stay lock-free; `Drop` unconditionally returns any remaining `reserved` bytes.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use nodedb_types::TenantId;

use crate::control::metrics::SystemMetrics;

use super::error::SpillError;

/// Shared across all Data Plane cores and Control Plane spill sites to bound active spill bytes.
#[derive(Debug, Default)]
pub struct SpillQuotaTracker {
    default_limit: AtomicU64,
    tenant_limits: RwLock<HashMap<TenantId, u64>>,
    tenant_usage: RwLock<HashMap<TenantId, Arc<AtomicU64>>>,
    file_leases: Mutex<HashMap<PathBuf, SpillLease>>,
    metrics: Option<Arc<SystemMetrics>>,
}

impl SpillQuotaTracker {
    /// Construct a tracker with `default_limit` (bytes, `0` = unlimited) and optional metrics.
    pub fn new(default_limit: u64, metrics: Option<Arc<SystemMetrics>>) -> Self {
        Self {
            default_limit: AtomicU64::new(default_limit),
            tenant_limits: RwLock::new(HashMap::new()),
            tenant_usage: RwLock::new(HashMap::new()),
            file_leases: Mutex::new(HashMap::new()),
            metrics,
        }
    }

    /// Park a coordinator-created spill file's [`SpillLease`] until cleanup releases `path`.
    pub fn register_file_lease(&self, path: PathBuf, lease: SpillLease) {
        self.file_leases
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(path, lease);
    }

    /// Release the [`SpillLease`] held for `path`, decrementing active tenant spill bytes.
    pub fn release_file_lease(&self, path: &Path) {
        self.file_leases
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(path);
    }

    /// Update the node-wide fallback limit (`QueryTuning::max_tenant_spill_bytes`).
    pub fn set_default_limit(&self, default_limit: u64) {
        self.default_limit.store(default_limit, Ordering::Relaxed);
    }

    /// Install or clear a per-tenant spill byte limit (`0` removes override and falls back to default).
    pub fn set_tenant_limit(&self, tenant_id: TenantId, limit_bytes: u64) {
        let mut limits = self
            .tenant_limits
            .write()
            .unwrap_or_else(|p| p.into_inner());
        if limit_bytes == 0 {
            limits.remove(&tenant_id);
        } else {
            limits.insert(tenant_id, limit_bytes);
        }
    }

    /// Remove any explicit per-tenant spill limit, reverting to the node default.
    pub fn remove_tenant_limit(&self, tenant_id: TenantId) {
        let mut limits = self
            .tenant_limits
            .write()
            .unwrap_or_else(|p| p.into_inner());
        limits.remove(&tenant_id);
    }

    /// Resolve effective byte limit for `tenant_id` (`0` = unlimited).
    pub fn effective_limit(&self, tenant_id: TenantId) -> u64 {
        let limits = self.tenant_limits.read().unwrap_or_else(|p| p.into_inner());
        limits
            .get(&tenant_id)
            .copied()
            .filter(|&limit| limit > 0)
            .unwrap_or_else(|| self.default_limit.load(Ordering::Relaxed))
    }

    /// Acquire a `SpillLease` for `tenant_id`. Set `enforce = false` for post-commit/event accounting.
    pub fn lease(self: &Arc<Self>, tenant_id: TenantId, enforce: bool) -> SpillLease {
        let usage = self.usage_slot(tenant_id);
        SpillLease {
            tracker: Arc::clone(self),
            tenant_id,
            usage,
            reserved: 0,
            enforce,
        }
    }

    /// Active spill bytes currently held across all leases for `tenant_id`.
    pub fn active_bytes(&self, tenant_id: TenantId) -> u64 {
        let usage = self.tenant_usage.read().unwrap_or_else(|p| p.into_inner());
        usage
            .get(&tenant_id)
            .map_or(0, |counter| counter.load(Ordering::Relaxed))
    }

    /// Sorted `(TenantId, active_bytes)` snapshot of all tracked tenants.
    pub fn snapshot_tenant_usage(&self) -> Vec<(TenantId, u64)> {
        let usage = self.tenant_usage.read().unwrap_or_else(|p| p.into_inner());
        let mut rows: Vec<(TenantId, u64)> = usage
            .iter()
            .map(|(&tid, counter)| (tid, counter.load(Ordering::Relaxed)))
            .collect();
        rows.sort_by_key(|(tid, _)| tid.as_u64());
        rows
    }

    /// Render `nodedb_tenant_spill_active_bytes{tenant="<id>"}` Prometheus series.
    pub fn write_prometheus(&self, out: &mut String) {
        let rows = self.snapshot_tenant_usage();
        if rows.is_empty() {
            return;
        }
        let _ = out.write_str(
            "# HELP nodedb_tenant_spill_active_bytes Active execution spill bytes per tenant\n\
             # TYPE nodedb_tenant_spill_active_bytes gauge\n",
        );
        for (tid, bytes) in rows {
            let _ = writeln!(
                out,
                "nodedb_tenant_spill_active_bytes{{tenant=\"{}\"}} {bytes}",
                tid.as_u64()
            );
        }
    }

    fn usage_slot(&self, tenant_id: TenantId) -> Arc<AtomicU64> {
        {
            let guard = self.tenant_usage.read().unwrap_or_else(|p| p.into_inner());
            if let Some(slot) = guard.get(&tenant_id) {
                return Arc::clone(slot);
            }
        }
        let mut guard = self.tenant_usage.write().unwrap_or_else(|p| p.into_inner());
        Arc::clone(
            guard
                .entry(tenant_id)
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        )
    }
}

/// RAII spill quota lease tied to a spill file or directory owner.
///
/// Not `Clone`: every charged byte belongs to exactly one lease so `Drop` releases cleanly.
#[derive(Debug)]
pub struct SpillLease {
    tracker: Arc<SpillQuotaTracker>,
    tenant_id: TenantId,
    usage: Arc<AtomicU64>,
    reserved: u64,
    enforce: bool,
}

impl SpillLease {
    /// Bytes currently charged and unreleased on this lease.
    pub fn reserved(&self) -> u64 {
        self.reserved
    }

    /// Tenant associated with this lease.
    pub fn tenant_id(&self) -> TenantId {
        self.tenant_id
    }

    /// Charge `bytes` before writing spill data; refuses with [`SpillError::QuotaExceeded`] when enforced.
    pub fn try_charge(&mut self, bytes: u64) -> Result<(), SpillError> {
        if bytes == 0 {
            return Ok(());
        }
        if self.enforce {
            let limit = self.tracker.effective_limit(self.tenant_id);
            if limit > 0 {
                let mut current = self.usage.load(Ordering::Acquire);
                loop {
                    let next = match current.checked_add(bytes) {
                        Some(n) if n <= limit => n,
                        _ => {
                            if let Some(m) = &self.tracker.metrics {
                                m.txn_spill_quota_rejections_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            return Err(SpillError::QuotaExceeded {
                                tenant_id: self.tenant_id.as_u64(),
                                used: current,
                                requested: bytes,
                                limit,
                            });
                        }
                    };
                    match self.usage.compare_exchange_weak(
                        current,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => break,
                        Err(actual) => current = actual,
                    }
                }
                self.record_charged(bytes);
                return Ok(());
            }
        }
        self.usage.fetch_add(bytes, Ordering::AcqRel);
        self.record_charged(bytes);
        Ok(())
    }

    /// Release `bytes` previously charged on this lease (clamped to `reserved`).
    pub fn release(&mut self, bytes: u64) {
        let to_release = bytes.min(self.reserved);
        if to_release == 0 {
            return;
        }
        self.reserved -= to_release;
        self.usage.fetch_sub(to_release, Ordering::AcqRel);
        if let Some(m) = &self.tracker.metrics {
            m.txn_spill_active_bytes
                .fetch_sub(to_release, Ordering::Relaxed);
        }
    }

    /// Release all bytes currently reserved on this lease.
    pub fn release_all(&mut self) {
        let all = self.reserved;
        self.release(all);
    }

    fn record_charged(&mut self, bytes: u64) {
        self.reserved = self.reserved.saturating_add(bytes);
        if let Some(m) = &self.tracker.metrics {
            m.txn_spill_bytes_total.fetch_add(bytes, Ordering::Relaxed);
            m.txn_spill_active_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

impl Drop for SpillLease {
    fn drop(&mut self) {
        self.release_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_enforcement_maps_to_execution_limit_and_releases_to_zero() {
        let metrics = Arc::new(SystemMetrics::new());
        let tracker = Arc::new(SpillQuotaTracker::new(0, Some(Arc::clone(&metrics))));
        let t1 = TenantId::new(11);
        tracker.set_tenant_limit(t1, 100);

        let mut lease = tracker.lease(t1, true);
        lease.try_charge(60).expect("within limit");
        assert_eq!(tracker.active_bytes(t1), 60);
        assert_eq!(metrics.txn_spill_bytes_total.load(Ordering::Relaxed), 60);
        assert_eq!(metrics.txn_spill_active_bytes.load(Ordering::Relaxed), 60);

        let err = lease.try_charge(50).expect_err("110 > 100 must refuse");
        assert!(matches!(
            err,
            SpillError::QuotaExceeded {
                tenant_id: 11,
                used: 60,
                requested: 50,
                limit: 100,
            }
        ));
        assert!(matches!(
            crate::Error::from(err),
            crate::Error::ExecutionLimitExceeded { .. }
        ));
        assert_eq!(
            metrics
                .txn_spill_quota_rejections_total
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(tracker.active_bytes(t1), 60);

        lease.release(20);
        assert_eq!(tracker.active_bytes(t1), 40);
        assert_eq!(metrics.txn_spill_active_bytes.load(Ordering::Relaxed), 40);

        drop(lease);
        assert_eq!(tracker.active_bytes(t1), 0);
        assert_eq!(metrics.txn_spill_active_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.txn_spill_bytes_total.load(Ordering::Relaxed), 60);
    }

    #[test]
    fn non_enforcing_lease_accounts_past_limit() {
        let metrics = Arc::new(SystemMetrics::new());
        let tracker = Arc::new(SpillQuotaTracker::new(50, Some(Arc::clone(&metrics))));
        let t1 = TenantId::new(7);

        let mut lease = tracker.lease(t1, false);
        lease
            .try_charge(128)
            .expect("enforce = false never refuses");
        assert_eq!(tracker.active_bytes(t1), 128);
        assert_eq!(
            metrics
                .txn_spill_quota_rejections_total
                .load(Ordering::Relaxed),
            0
        );

        let mut prom = String::new();
        tracker.write_prometheus(&mut prom);
        assert!(prom.contains("nodedb_tenant_spill_active_bytes{tenant=\"7\"} 128"));

        drop(lease);
        assert_eq!(tracker.active_bytes(t1), 0);
    }

    #[test]
    fn multi_tenant_isolation_and_default_fallback() {
        let tracker = Arc::new(SpillQuotaTracker::new(80, None));
        let t1 = TenantId::new(1);
        let t2 = TenantId::new(2);
        tracker.set_tenant_limit(t1, 40);

        let mut l1 = tracker.lease(t1, true);
        let mut l2 = tracker.lease(t2, true);
        l1.try_charge(40).expect("t1 uses its override limit");
        assert!(l1.try_charge(1).is_err());

        // t2 keeps the node default limit of 80.
        l2.try_charge(70).expect("t2 unaffected by t1 override");
        assert_eq!(tracker.active_bytes(t1), 40);
        assert_eq!(tracker.active_bytes(t2), 70);

        // Removing t1 override falls back to default 80.
        tracker.remove_tenant_limit(t1);
        l1.try_charge(30).expect("t1 inherits default 80");
        assert_eq!(tracker.active_bytes(t1), 70);

        // Dropping leases returns both counters to zero.
        drop(l1);
        drop(l2);
        assert_eq!(tracker.snapshot_tenant_usage(), vec![(t1, 0), (t2, 0)]);
    }
}
