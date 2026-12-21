// SPDX-License-Identifier: BUSL-1.1

//! Single-node surrogate allocation via a local `AtomicU64` — no Raft
//! round-trip. Exposes only `alloc_one`/`alloc`; never the cluster
//! HiLo reservation methods.

use std::ops::RangeInclusive;

use nodedb_types::Surrogate;

use super::error::SurrogateAllocError;
use super::watermark::Watermark;

/// Local (non-replicated) surrogate counter.
pub struct LocalCounter {
    watermark: Watermark,
}

impl LocalCounter {
    pub(super) fn new(hwm: u32) -> Self {
        Self {
            watermark: Watermark::new(hwm),
        }
    }

    /// Allocate one surrogate. `Exhausted` if the u32 space is full.
    pub fn alloc_one(&self) -> Result<Surrogate, SurrogateAllocError> {
        let prev = self.watermark.fetch_add_raw(1);
        if prev > u64::from(u32::MAX) {
            self.watermark.pin_exhausted();
            return Err(SurrogateAllocError::Exhausted);
        }
        Ok(Surrogate::new(prev as u32))
    }

    /// Allocate `n` contiguous surrogates as an inclusive range.
    pub fn alloc(&self, n: u32) -> Result<RangeInclusive<Surrogate>, SurrogateAllocError> {
        if n == 0 {
            return Err(SurrogateAllocError::EmptyBatch);
        }
        let prev = self.watermark.fetch_add_raw(u64::from(n));
        let last = prev + u64::from(n) - 1;
        if last > u64::from(u32::MAX) {
            self.watermark.pin_exhausted();
            return Err(SurrogateAllocError::Exhausted);
        }
        Ok(Surrogate::new(prev as u32)..=Surrogate::new(last as u32))
    }

    /// Highest surrogate ever issued — `0` if none yet.
    pub fn current_hwm(&self) -> u32 {
        self.watermark.current_hwm()
    }

    /// Idempotently raise the high-watermark to at least `new_hwm`.
    pub fn restore_hwm(&self, new_hwm: u32) {
        self.watermark.restore(new_hwm);
    }
}

#[cfg(test)]
#[path = "local_tests.rs"]
mod tests;
