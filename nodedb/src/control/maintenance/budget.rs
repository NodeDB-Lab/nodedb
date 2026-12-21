// SPDX-License-Identifier: BUSL-1.1

//! Per-database background-task CPU budget tracking.
//!
//! Each database is allocated a fraction of core time for background
//! maintenance tasks (compaction, index link repair, edge sweeps, etc.).
//! The fraction is `maintenance_cpu_pct / 100 * 60` CPU-seconds per minute.
//!
//! Wall-clock time is used as a proxy for CPU time on a per-task basis
//! because maintenance tasks run on a dedicated scheduler that controls
//! their interleaving with interactive work. On a single-threaded Data
//! Plane core the approximation is exact; on a multi-core executor it
//! slightly overestimates CPU seconds by scheduling jitter, which is
//! conservative (it causes earlier deferral, never later).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use nodedb_types::DatabaseId;

/// Single slot in the 60-bucket sliding window.
#[derive(Clone, Default)]
struct Bucket {
    /// Wall-clock CPU-seconds consumed in this one-second slot.
    consumed_secs: f64,
}

/// Per-database sliding-window consumption tracker (60×1-second buckets).
struct DbWindow {
    buckets: [Bucket; 60],
    /// UNIX-style second index of the last bucket written (wraps at 60).
    last_bucket_secs: u64,
}

impl DbWindow {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| Bucket::default()),
            last_bucket_secs: 0,
        }
    }

    /// Advance to `now_secs`, zeroing any buckets that have rolled off.
    fn advance(&mut self, now_secs: u64) {
        if now_secs <= self.last_bucket_secs {
            return;
        }
        let elapsed = (now_secs - self.last_bucket_secs).min(60);
        for i in 1..=elapsed {
            let idx = ((self.last_bucket_secs + i) % 60) as usize;
            self.buckets[idx] = Bucket::default();
        }
        self.last_bucket_secs = now_secs;
    }

    /// Total CPU-seconds consumed in the current 60-second window.
    fn window_total(&self) -> f64 {
        self.buckets.iter().map(|b| b.consumed_secs).sum()
    }

    /// Record `secs` of consumption in the current second bucket.
    fn record(&mut self, now_secs: u64, secs: f64) {
        self.advance(now_secs);
        let idx = (now_secs % 60) as usize;
        self.buckets[idx].consumed_secs += secs;
    }
}

/// Shared tracker for per-database maintenance CPU budgets.
///
/// Thread-safe: all mutations hold the inner mutex briefly.
/// Designed to be held as `Arc<MaintenanceBudgetTracker>` by the
/// Data Plane `CoreLoop` and by tests.
pub struct MaintenanceBudgetTracker {
    inner: Mutex<TrackerInner>,
}

struct TrackerInner {
    /// Per-database sliding windows.
    windows: HashMap<DatabaseId, DbWindow>,
    /// Per-database CPU-seconds cap per minute.
    /// Derived from `maintenance_cpu_pct / 100.0 * 60.0`.
    caps: HashMap<DatabaseId, f64>,
    /// Per-database cumulative lease wall microseconds since process start.
    lease_micros: HashMap<DatabaseId, u64>,
    /// Estimated CPU-seconds reserved by active leases per database.
    reserved_secs: HashMap<DatabaseId, f64>,
    /// Current incarnation id per live database so leases from before
    /// `clear_database` cannot recreate removed state on drop.
    generations: HashMap<DatabaseId, u64>,
    next_generation: u64,
}

impl TrackerInner {
    fn new() -> Self {
        Self {
            windows: HashMap::new(),
            caps: HashMap::new(),
            lease_micros: HashMap::new(),
            reserved_secs: HashMap::new(),
            generations: HashMap::new(),
            next_generation: 0,
        }
    }

    fn cap_for(&self, db: DatabaseId) -> f64 {
        self.caps.get(&db).copied().unwrap_or(f64::INFINITY)
    }

    fn window_for_mut(&mut self, db: DatabaseId) -> &mut DbWindow {
        self.windows.entry(db).or_insert_with(DbWindow::new)
    }

    fn generation_for_mut(&mut self, db: DatabaseId) -> u64 {
        if let Some(&generation) = self.generations.get(&db) {
            return generation;
        }
        self.next_generation = self.next_generation.wrapping_add(1);
        let generation = self.next_generation;
        self.generations.insert(db, generation);
        generation
    }
}

impl std::fmt::Debug for MaintenanceBudgetTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MaintenanceBudgetTracker { .. }")
    }
}

impl MaintenanceBudgetTracker {
    /// Create a new tracker with no per-database caps configured.
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(TrackerInner::new()),
        }
    }

    /// Install or replace the maintenance CPU cap for `db`.
    ///
    /// `maintenance_cpu_pct` is the `QuotaRecord` field (0–100).
    /// 0 means "no cap" — the resulting cap is set to `f64::INFINITY`.
    pub fn set_cap(&self, db: DatabaseId, maintenance_cpu_pct: u8) {
        let cap = if maintenance_cpu_pct == 0 {
            f64::INFINITY
        } else {
            (maintenance_cpu_pct as f64 / 100.0) * 60.0
        };
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.caps.insert(db, cap);
    }

    /// Cumulative lease wall seconds per database since process start.
    ///
    /// Counts every released lease. Unlike the sliding window, entries never expire.
    pub fn cumulative_lease_secs_snapshot(&self) -> Vec<(DatabaseId, f64)> {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .lease_micros
            .iter()
            .map(|(db, micros)| (*db, *micros as f64 / 1_000_000.0))
            .collect()
    }

    /// Remove all window, cap, reservation, and cumulative state of a dropped database.
    pub fn clear_database(&self, db: DatabaseId) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.windows.remove(&db);
        inner.caps.remove(&db);
        inner.lease_micros.remove(&db);
        inner.reserved_secs.remove(&db);
        inner.generations.remove(&db);
    }

    /// Attempt to acquire a maintenance lease for `db`.
    ///
    /// Returns `Some(MaintenanceLease)` when
    /// `consumed + reserved + estimated_secs ≤ cap` for the current 60-second
    /// window. Returns `None` when the database is over its budget (caller
    /// should defer the task to the next window).
    ///
    /// `estimated_secs` is reserved while the lease is held so overlapping
    /// callers cannot all pass pre-screening against the same remaining budget.
    /// On drop, the reservation is released and actual elapsed time is recorded.
    pub fn try_acquire(
        self: &Arc<Self>,
        db: DatabaseId,
        estimated_secs: f64,
    ) -> Option<MaintenanceLease> {
        let now_secs = current_secs();
        // A negative estimate must not offset consumed time. NaN stays NaN and
        // fails the cap comparison below.
        let estimate = if estimated_secs.is_nan() {
            estimated_secs
        } else {
            estimated_secs.max(0.0)
        };
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let cap = inner.cap_for(db);
        let consumed = {
            let window = inner.window_for_mut(db);
            window.advance(now_secs);
            window.window_total()
        };
        let reserved = inner.reserved_secs.get(&db).copied().unwrap_or(0.0);

        if consumed + reserved + estimate <= cap {
            let generation = inner.generation_for_mut(db);
            let reserved_this = if estimate.is_finite() { estimate } else { 0.0 };
            if reserved_this > 0.0 {
                *inner.reserved_secs.entry(db).or_insert(0.0) += reserved_this;
            }
            Some(MaintenanceLease {
                tracker: Arc::clone(self),
                db,
                generation,
                reserved_secs: reserved_this,
                start: Instant::now(),
            })
        } else {
            None
        }
    }
}

impl Default for MaintenanceBudgetTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII lease returned by [`MaintenanceBudgetTracker::try_acquire`].
///
/// On drop, the lease releases its reserved estimate and records actual
/// elapsed wall-clock seconds into the database's sliding window, unless
/// `clear_database` has already dropped this lease's database incarnation.
pub struct MaintenanceLease {
    tracker: Arc<MaintenanceBudgetTracker>,
    db: DatabaseId,
    generation: u64,
    reserved_secs: f64,
    start: Instant,
}

impl Drop for MaintenanceLease {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let now_secs = current_secs();
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let mut inner = self.tracker.inner.lock().unwrap_or_else(|p| p.into_inner());
        if inner.generations.get(&self.db).copied() != Some(self.generation) {
            return;
        }
        if self.reserved_secs > 0.0
            && let Some(reserved) = inner.reserved_secs.get_mut(&self.db)
        {
            *reserved = (*reserved - self.reserved_secs).max(0.0);
            if *reserved == 0.0 {
                inner.reserved_secs.remove(&self.db);
            }
        }
        inner
            .window_for_mut(self.db)
            .record(now_secs, elapsed.as_secs_f64());
        let total = inner.lease_micros.entry(self.db).or_insert(0);
        *total = total.saturating_add(micros);
    }
}

impl std::fmt::Debug for MaintenanceLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintenanceLease")
            .field("db", &self.db)
            .finish()
    }
}

/// Current wall-clock second (wraps every ~584 billion years).
fn current_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "budget_tests.rs"]
mod tests;
