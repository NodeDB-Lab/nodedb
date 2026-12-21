// SPDX-License-Identifier: BUSL-1.1

use std::sync::atomic::{AtomicU64, Ordering};

// ── Re-export shared Lsn from nodedb-types ──
pub use nodedb_types::Lsn;

// ── Origin-only: thread-safe LSN generator (uses AtomicU64, not WASM-safe) ──

/// Thread-safe monotonic LSN generator.
pub struct LsnGenerator {
    current: AtomicU64,
}

impl LsnGenerator {
    pub const fn new(start: u64) -> Self {
        Self {
            current: AtomicU64::new(start),
        }
    }

    /// Atomically increment and return the next LSN.
    pub fn next(&self) -> Lsn {
        Lsn::new(self.current.fetch_add(1, Ordering::Relaxed) + 1)
    }

    /// Current value without incrementing (for snapshot watermarks).
    pub fn current(&self) -> Lsn {
        Lsn::new(self.current.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
#[path = "lsn_tests.rs"]
mod tests;
