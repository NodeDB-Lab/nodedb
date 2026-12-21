// SPDX-License-Identifier: BUSL-1.1

//! `SurrogateRegistry` — thread-safe monotonic surrogate allocator.
//! Owns flush-cadence bookkeeping generically; allocation itself goes
//! through whichever `SurrogateRegistryMode` this node was built with.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use super::super::persist::SurrogateHwmPersist;
use super::cluster::ClusterCounter;
use super::consts::{FLUSH_ELAPSED_THRESHOLD, FLUSH_OPS_THRESHOLD};
use super::error::{SurrogateAllocError, SurrogatePromotionError};
use super::local::LocalCounter;
use super::mode::SurrogateRegistryMode;

/// Thread-safe surrogate allocator. See module docs.
pub struct SurrogateRegistry {
    mode: SurrogateRegistryMode,
    /// Allocations since the last flush. `Local`-mode bookkeeping only —
    /// `Cluster` mode is persisted by the `SurrogateReserve` apply path.
    allocs_since_flush: AtomicU64,
    /// Wall-clock anchor for the elapsed-time flush trigger.
    last_flush_at: Mutex<Instant>,
}

impl SurrogateRegistry {
    /// Create an empty `Local` registry — first allocation returns
    /// `Surrogate(1)`.
    pub fn new() -> Self {
        Self::from_persisted_hwm(0)
    }

    /// Restore a `Local` registry from a persisted high-watermark. Next
    /// allocation returns `hwm + 1`.
    pub fn from_persisted_hwm(hwm: u32) -> Self {
        Self {
            mode: SurrogateRegistryMode::Local(LocalCounter::new(hwm)),
            allocs_since_flush: AtomicU64::new(0),
            last_flush_at: Mutex::new(Instant::now()),
        }
    }

    /// Restore a `Cluster` registry from a persisted high-watermark and
    /// applied-reserve cursor. `Cluster` vs `Local` is a static,
    /// deployment-time choice made by the caller — never inferred here.
    pub fn from_persisted_cluster(hwm: u32, reserve_index: u64) -> Self {
        Self {
            mode: SurrogateRegistryMode::Cluster(ClusterCounter::new(hwm, reserve_index)),
            allocs_since_flush: AtomicU64::new(0),
            last_flush_at: Mutex::new(Instant::now()),
        }
    }

    /// The counter backing this registry. Callers match on this to reach
    /// mode-specific methods (see `assign/cluster_reserve.rs`).
    pub fn mode(&self) -> &SurrogateRegistryMode {
        &self.mode
    }

    /// Highest surrogate ever issued — `0` if no allocations yet.
    pub fn current_hwm(&self) -> u32 {
        match &self.mode {
            SurrogateRegistryMode::Local(c) => c.current_hwm(),
            SurrogateRegistryMode::Cluster(c) => c.current_hwm(),
        }
    }

    /// Idempotently raise the high-watermark to at least `new_hwm`.
    /// Valid in either mode — a `bind()` or WAL/Raft replay can advance
    /// the floor regardless of how this node allocates fresh surrogates.
    pub fn restore_hwm(&self, new_hwm: u32) -> Result<(), SurrogateAllocError> {
        match &self.mode {
            SurrogateRegistryMode::Local(c) => c.restore_hwm(new_hwm),
            SurrogateRegistryMode::Cluster(c) => c.restore_hwm(new_hwm),
        }
        Ok(())
    }

    /// Record `n` local allocations against the flush-cadence counters.
    /// Called by the hot path after a successful `Local` draw only.
    pub(crate) fn record_allocs(&self, n: u64) {
        self.allocs_since_flush.fetch_add(n, Ordering::AcqRel);
    }

    /// True if the periodic-flush thresholds (ops or elapsed) are tripped.
    pub fn should_flush(&self) -> bool {
        if self.allocs_since_flush.load(Ordering::Acquire) >= FLUSH_OPS_THRESHOLD {
            return true;
        }
        if let Ok(last) = self.last_flush_at.lock() {
            return last.elapsed() >= FLUSH_ELAPSED_THRESHOLD;
        }
        false
    }

    /// Persist the current high-watermark and reset flush counters.
    pub fn flush(&self, persist: &dyn SurrogateHwmPersist) -> Result<(), SurrogateAllocError> {
        let hwm = self.current_hwm();
        persist
            .checkpoint(hwm)
            .map_err(|e| SurrogateAllocError::FlushFailed {
                detail: e.to_string(),
            })?;
        self.allocs_since_flush.store(0, Ordering::Release);
        if let Ok(mut guard) = self.last_flush_at.lock() {
            *guard = Instant::now();
        }
        Ok(())
    }

    /// Promote a `Local` registry into `Cluster` mode. Always fails
    /// today: the barrier that would flush this node's local hwm into
    /// `G` before promotion is safe does not exist yet. A typed error
    /// here, not a silent switch, is deliberate — see follow-up work.
    pub fn promote_to_cluster(&mut self) -> Result<(), SurrogatePromotionError> {
        match &self.mode {
            SurrogateRegistryMode::Cluster(_) => Ok(()),
            SurrogateRegistryMode::Local(_) => Err(SurrogatePromotionError::BarrierNotImplemented),
        }
    }

    /// Test-only: force the elapsed-flush trigger to fire on the next
    /// `should_flush` call by rewinding the wall-clock anchor.
    #[cfg(test)]
    fn rewind_flush_clock(&self, by: std::time::Duration) {
        if let Ok(mut guard) = self.last_flush_at.lock()
            && let Some(earlier) = guard.checked_sub(by)
        {
            *guard = earlier;
        }
    }
}

impl Default for SurrogateRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
