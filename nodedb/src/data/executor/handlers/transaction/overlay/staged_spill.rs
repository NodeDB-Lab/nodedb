// SPDX-License-Identifier: BUSL-1.1

//! Spilling a staging overlay's hot tier.
//!
//! `[tuning.query] max_txn_overlay_bytes` is the hot-tier threshold of one
//! overlay. A staged mutation that lifts the hot weight past it writes every
//! hot tier as a sorted run, moves the row-sized journal entries to a
//! journal file, and empties the hot tier. The runs keep a key bloom and a
//! sparse index in RAM.

use super::staged::TxnOverlay;

impl TxnOverlay {
    /// Weight of every hot tier and of the in-RAM journal entries.
    pub fn hot_bytes(&self) -> usize {
        self.collections
            .values()
            .map(super::staged::CollectionOverlay::hot_bytes)
            .sum::<usize>()
            + self.journal.tail_bytes()
    }

    /// RAM the spilled tiers keep: blooms, run indexes and the journal index.
    pub fn spilled_heap_bytes(&self) -> usize {
        self.collections
            .values()
            .map(|o| {
                o.by_surrogate.run_heap_bytes()
                    + o.doc_id_to_surrogate.run_heap_bytes()
                    + o.ttl_by_surrogate.run_heap_bytes()
                    + o.valid_by_surrogate.run_heap_bytes()
                    + o.base_pk_by_surrogate.run_heap_bytes()
                    + o.wal_surrogate_by_slot.run_heap_bytes()
            })
            .sum::<usize>()
            + self.journal.spilled_heap_bytes()
    }

    /// Spill when the hot weight passed the threshold. Called by every
    /// mutator after it staged.
    pub(super) fn spill_past_threshold(&mut self) -> crate::Result<()> {
        if self.hot_bytes() <= self.space.threshold() {
            return Ok(());
        }
        self.spill()
    }

    /// Write every hot tier and the row-sized journal entries to the spill
    /// directory. An error part way leaves the overlay unusable.
    pub(super) fn spill(&mut self) -> crate::Result<()> {
        self.guard()?;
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
#[path = "staged_spill_tests.rs"]
mod tests;
