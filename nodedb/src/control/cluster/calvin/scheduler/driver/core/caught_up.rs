// SPDX-License-Identifier: BUSL-1.1

//! The scheduler's caught-up report and its fully-applied watermark.

use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH;

impl Scheduler {
    /// Whether the scheduler has caught up to the rebuild target epoch.
    ///
    /// `rebuild_target_epoch` is seeded from the ledger's highest applied
    /// epoch (see `CalvinAppliedLedger::max_applied_epoch`):
    /// [`NOT_YET_APPLIED_EPOCH`] means the ledger holds NO applied position
    /// for this vShard — a greenfield node with no Calvin history — never a
    /// real epoch (epoch 0 with markers reports `0`, distinct from the
    /// sentinel). With nothing to rebuild, such a node is trivially caught up.
    ///
    /// `fully_applied_epoch()` is conservatively seeded to the same sentinel by
    /// recovery (the watermark only advances once the sequencer's re-fan-out
    /// supplies per-epoch expected-position counts) — it does NOT mean "nothing
    /// left to apply". Comparing `u64::MAX >= rebuild_target_epoch` will
    /// therefore report caught-up before a single epoch was actually
    /// re-applied. So: sentinel `fully_applied_epoch` is caught-up ONLY when
    /// there is genuinely no rebuild target; otherwise it must NOT be treated as
    /// "ahead of everything".
    pub fn is_caught_up(&self) -> bool {
        if self.rebuild_target_epoch == NOT_YET_APPLIED_EPOCH {
            // No Calvin history for this vShard — nothing to rebuild.
            return true;
        }
        let fully_applied = self.applied.fully_applied_epoch();
        if fully_applied == NOT_YET_APPLIED_EPOCH {
            // Nothing proven fully-applied yet, but a real target exists.
            return false;
        }
        fully_applied >= self.rebuild_target_epoch
    }

    /// Report this scheduler caught up to the readiness gate, once
    /// [`Self::is_caught_up`] holds.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn publish_caught_up(&self) {
        if self.caught_up.is_caught_up() || !self.is_caught_up() {
            return;
        }
        self.caught_up.mark_caught_up();
        tracing::info!(
            vshard_id = self.vshard_id,
            rebuild_target_epoch = self.rebuild_target_epoch,
            fully_applied_epoch = self.applied.fully_applied_epoch(),
            "calvin scheduler caught up to its rebuild target"
        );
    }

    /// Publish an advanced fully-applied watermark to the metrics gauge and the
    /// shared applied-epoch counter.
    ///
    /// `CalvinLocalState::last_applied_epoch` MUST reflect the FULLY-applied
    /// epoch, never an epoch that has only some of its positions committed.
    /// `fetch_max` keeps it monotonic across all per-vShard schedulers writing
    /// the counter.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn publish_watermark(
        &mut self,
        watermark: u64,
    ) {
        self.metrics.update_last_applied_epoch(watermark);
        self.ledger.fold(watermark);
        self.caught_up.report_watermark(watermark);
        self.shared
            .calvin
            .last_applied_epoch
            .fetch_max(watermark, std::sync::atomic::Ordering::Release);
        // A marker passes once every epoch delivered before it folded.
        self.report_passed_cuts();
        self.publish_caught_up();
    }
}

#[cfg(test)]
#[path = "caught_up_tests.rs"]
mod tests;
