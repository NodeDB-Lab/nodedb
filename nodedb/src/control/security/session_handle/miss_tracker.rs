// SPDX-License-Identifier: BUSL-1.1

//! Resolve-miss observability: per-tenant counters + per-connection
//! spike detector.
//!
//! Two separate jobs:
//!
//! - `TenantMissCounters` — monotonic counter keyed by `TenantId`. Scraped
//!   by `/metrics` for Grafana; feeds the `session_handle.resolve_miss_total`
//!   tagged counter.
//! - `PerConnectionSpikeDetector` — sliding-window detector keyed by
//!   connection. When more than `threshold` misses land inside `window` on
//!   a single connection, the detector fires once (`Fired`) and then stays
//!   quiet until the window empties again — no audit-event storms.
//!
//! A fingerprint-rejected resolution counts as a miss here too. From the
//! caller's perspective it's indistinguishable from an unknown handle;
//! observability should reflect that.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::RwLock;

use crate::types::TenantId;

#[derive(Default)]
pub(super) struct TenantMissCounters {
    by_tenant: RwLock<HashMap<TenantId, AtomicU64>>,
}

impl TenantMissCounters {
    pub(super) fn increment(&self, tenant_id: TenantId) {
        // Fast path: reader lock + existing entry.
        {
            let map = self.by_tenant.read();
            if let Some(counter) = map.get(&tenant_id) {
                counter.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        // Slow path: insert.
        let mut map = self.by_tenant.write();
        map.entry(tenant_id)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn get(&self, tenant_id: TenantId) -> u64 {
        let map = self.by_tenant.read();
        map.get(&tenant_id)
            .map(|c| c.load(Ordering::Relaxed))
            .unwrap_or(0)
    }
}

/// Outcome of recording a miss into the per-connection spike detector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SpikeOutcome {
    /// Within threshold; nothing to do.
    Quiet,
    /// Threshold crossed; caller should emit a single audit event.
    Fired,
}

pub(super) struct PerConnectionSpikeDetector {
    threshold: u32,
    window: Duration,
    state: RwLock<HashMap<String, ConnectionSpikeState>>,
}

struct ConnectionSpikeState {
    misses: VecDeque<Instant>,
    /// True while the spike is still active — prevents re-firing audit
    /// events on every subsequent miss. Cleared when the window empties.
    fired: bool,
}

impl PerConnectionSpikeDetector {
    pub(super) fn new(threshold: u32, window: Duration) -> Self {
        Self {
            threshold,
            window,
            state: RwLock::new(HashMap::new()),
        }
    }

    pub(super) fn record(&self, conn_key: &str) -> SpikeOutcome {
        self.record_at(conn_key, Instant::now())
    }

    pub(super) fn record_at(&self, conn_key: &str, now: Instant) -> SpikeOutcome {
        let mut state = self.state.write();
        let cutoff = now.checked_sub(self.window).unwrap_or(now);

        let entry = state
            .entry(conn_key.to_string())
            .or_insert_with(|| ConnectionSpikeState {
                misses: VecDeque::new(),
                fired: false,
            });

        while let Some(front) = entry.misses.front() {
            if *front < cutoff {
                entry.misses.pop_front();
            } else {
                break;
            }
        }
        entry.misses.push_back(now);

        let count = entry.misses.len() as u32;
        if count < self.threshold {
            // Dropped below threshold after eviction — re-arm for the next spike.
            entry.fired = false;
            return SpikeOutcome::Quiet;
        }

        if entry.fired {
            SpikeOutcome::Quiet
        } else {
            entry.fired = true;
            SpikeOutcome::Fired
        }
    }

    pub(super) fn forget(&self, conn_key: &str) {
        let mut state = self.state.write();
        state.remove(conn_key);
    }
}

#[cfg(test)]
#[path = "miss_tracker_tests.rs"]
mod tests;
