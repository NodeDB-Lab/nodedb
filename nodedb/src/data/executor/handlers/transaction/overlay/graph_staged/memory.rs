// SPDX-License-Identifier: BUSL-1.1

//! Hot-tier accounting and spilling of the GRAPH overlay.
//!
//! `[tuning.query] max_txn_overlay_bytes` is the overlay's hot-tier
//! threshold. A staged mutation that lifts the hot weight past it writes
//! every hot tier and the in-RAM journal to the spill directory.

use super::txn_overlay::GraphTxnOverlay;

impl GraphTxnOverlay {
    /// Weight of every hot tier and of the in-RAM journal.
    pub fn hot_bytes(&self) -> usize {
        self.collections
            .values()
            .map(super::types::GraphCollectionOverlay::hot_bytes)
            .sum::<usize>()
            + self.journal.tail_bytes()
    }

    /// RAM the spilled tiers keep: blooms, run indexes and the journal index.
    pub fn spilled_heap_bytes(&self) -> usize {
        self.collections
            .values()
            .map(super::types::GraphCollectionOverlay::spilled_heap_bytes)
            .sum::<usize>()
            + self.journal.spilled_heap_bytes()
    }

    /// Spill when the hot weight passed the threshold. Called by every
    /// mutator after it staged. An error part way leaves the overlay
    /// unusable.
    pub(super) fn spill_past_threshold(&mut self) -> crate::Result<()> {
        if self.hot_bytes() <= self.space.threshold() {
            return Ok(());
        }
        let result = self.spill_tiers();
        if let Err(e) = &result {
            self.poisoned = Some(e.to_string());
        }
        result
    }

    fn spill_tiers(&mut self) -> crate::Result<()> {
        for overlay in self.collections.values_mut() {
            overlay.spill(&mut self.space)?;
        }
        self.journal.spill(&mut self.space)
    }
}

#[cfg(test)]
#[path = "memory_tests.rs"]
mod tests;
