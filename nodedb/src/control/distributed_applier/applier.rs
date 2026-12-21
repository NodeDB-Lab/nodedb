// SPDX-License-Identifier: BUSL-1.1

//! `DistributedApplier` — `CommitApplier` impl that queues committed Raft
//! entries onto a bounded mpsc channel for the background apply loop.
//!
//! Raft re-delivers committed entries: each tick collects from
//! `last_applied + 1`, and `last_applied` only moves after the applier returns,
//! so any entry proposed while a batch is still in flight re-collects the whole
//! in-flight prefix. The applier is therefore the point that must be idempotent
//! per Raft log index — the same rule the metadata cache applies to group 0.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;
use tracing::{debug, warn};

use nodedb_cluster::raft_loop::CommitApplier;
use nodedb_raft::message::LogEntry;

use super::propose_tracker::ProposeTracker;

/// Queued entry for the background apply loop.
pub struct ApplyBatch {
    pub(crate) group_id: u64,
    pub(crate) entries: Vec<LogEntry>,
}

/// CommitApplier that queues committed entries for async Data Plane execution.
///
/// Uses a bounded tokio mpsc channel: `apply_committed()` is called from the
/// sync Raft tick loop and pushes non-blockingly. A background async task
/// reads from the channel, dispatches each write to the Data Plane, and
/// notifies any waiting proposers.
pub struct DistributedApplier {
    apply_tx: mpsc::Sender<ApplyBatch>,
    tracker: Arc<ProposeTracker>,
    /// Per-group highest Raft log index this applier has already HANDED OFF —
    /// either completed in place (a leader-change no-op) or accepted onto the
    /// apply channel. Entries at or below it are re-deliveries and are dropped.
    ///
    /// The watermark advances at hand-off, not at hand-back, because the apply
    /// channel is single-consumer: once an entry is on it, `run_apply_loop`
    /// owns it and will apply it exactly once. It deliberately does NOT advance
    /// for entries a full channel rejected — those are genuinely undelivered
    /// and must be re-collected on the next tick.
    delivered: Mutex<HashMap<u64, u64>>,
}

impl DistributedApplier {
    pub fn new(apply_tx: mpsc::Sender<ApplyBatch>, tracker: Arc<ProposeTracker>) -> Self {
        Self {
            apply_tx,
            tracker,
            delivered: Mutex::new(HashMap::new()),
        }
    }

    /// Access the tracker (for registering propose waiters).
    pub fn tracker(&self) -> &Arc<ProposeTracker> {
        &self.tracker
    }

    /// Claim every entry above this group's watermark, moving the watermark in
    /// the SAME critical section as the read.
    ///
    /// Returns the watermark that was in force, so the caller filters against
    /// the range it claimed. Reading and advancing under separate acquisitions
    /// lets two concurrent calls for one group claim the same entries and hand
    /// the batch off twice, applying every append-shaped write in it twice.
    fn claim_undelivered(&self, group_id: u64, entries: &[LogEntry]) -> u64 {
        let mut delivered = self.delivered.lock().unwrap_or_else(|p| p.into_inner());
        let slot = delivered.entry(group_id).or_insert(0);
        let watermark = *slot;
        if let Some(last) = entries.iter().rfind(|e| e.index > watermark) {
            *slot = last.index;
        }
        watermark
    }

    /// Return the watermark to `index` when the claim could not be handed off.
    ///
    /// Only moves it back when it still holds `claimed`, so a concurrent claim
    /// that already advanced past this batch is never pulled backwards.
    fn release_claim(&self, group_id: u64, claimed: u64, index: u64) {
        let mut delivered = self.delivered.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(slot) = delivered.get_mut(&group_id)
            && *slot == claimed
        {
            *slot = index;
        }
    }
}

impl CommitApplier for DistributedApplier {
    fn apply_committed(&self, group_id: u64, entries: &[LogEntry]) -> u64 {
        let last_index = entries.last().map(|e| e.index).unwrap_or(0);

        // Drop the re-delivered prefix. The gate is the Raft log INDEX and
        // nothing else: a committed index is final (committed entries are never
        // truncated or rewritten), so "index already handed off" is exactly
        // "already applied" and can never suppress a genuinely new entry.
        //
        // Without it every re-delivery re-runs the whole batch: an append-shaped
        // write (spatial/columnar/timeseries insert, predicated update) lands
        // twice in the engine AND mints a second WAL redo record, AFTER triggers
        // and DML audit fire twice, and `ProposeTracker::complete` runs a second
        // time on an index whose waiter was already resolved and removed —
        // parking an orphan `Completed` slot that nothing ever reaps.
        let watermark = self.claim_undelivered(group_id, entries);
        // Take each index at most once. A batch that repeats an index hands the
        // same committed entry to the apply loop twice, and an append-shaped
        // write (spatial/columnar/timeseries insert) lands twice with it — a
        // PK-carrying write absorbs the repeat as an upsert and hides it.
        let mut taken = watermark;
        let mut fresh: Vec<&LogEntry> = Vec::with_capacity(entries.len());
        for e in entries {
            if e.index > taken {
                taken = e.index;
                fresh.push(e);
            }
        }
        if fresh.is_empty() {
            debug!(
                group_id,
                watermark, last_index, "skipping fully re-delivered committed batch"
            );
            return last_index;
        }
        let fresh_last = fresh.last().map(|e| e.index).unwrap_or(last_index);

        // Empty entries are Raft leader-transition no-ops. They go to the apply
        // loop with the rest of the batch: the loop resolves a waiter at a
        // no-op's index with `RetryableLeaderChange`, and moves the applied
        // watermark past the no-op only once every entry before it finished.
        let batch: Vec<LogEntry> = fresh.iter().map(|e| (*e).clone()).collect();
        let first_index = batch.first().map(|e| e.index).unwrap_or(fresh_last);
        let count = batch.len();

        // A group whose window is full waits: Raft delivers the batch again on
        // a later tick. Every other group keeps its own window.
        if !self.tracker.window().try_admit(group_id, count) {
            debug!(
                group_id,
                outstanding = self.tracker.window().outstanding(group_id),
                "apply window full, entries will be retried on next tick"
            );
            self.release_claim(group_id, fresh_last, first_index.saturating_sub(1));
            return 0;
        }

        // Push to background task. If the channel is full, log a warning
        // but don't block the tick loop.
        if let Err(e) = self.apply_tx.try_send(ApplyBatch {
            group_id,
            entries: batch,
        }) {
            warn!(group_id, error = %e, "apply queue full, entries will be retried on next tick");
            self.tracker.window().release(group_id, count);
            // Release the claim: every entry of the batch is re-collected on
            // the next tick.
            self.release_claim(group_id, fresh_last, first_index.saturating_sub(1));
            // Don't advance applied index — entries will be re-delivered.
            return 0;
        }

        last_index
    }
}

/// Create a DistributedApplier and the channel for the background apply loop.
///
/// Returns (applier, receiver). Spawn `run_apply_loop` with the receiver.
pub fn create_distributed_applier(
    tracker: Arc<ProposeTracker>,
) -> (DistributedApplier, mpsc::Receiver<ApplyBatch>) {
    let (tx, rx) = mpsc::channel(1024);
    let applier = DistributedApplier::new(tx, tracker);
    (applier, rx)
}

#[cfg(test)]
#[path = "applier_tests.rs"]
mod tests;
