// SPDX-License-Identifier: BUSL-1.1

//! Sequencer-fan-out catch-up drain for the Calvin scheduler.
//!
//! The sequencer state machine fans each committed `SchedulerInput` out to the
//! per-vShard scheduler channels with a bounded `try_send`. On a Full/Closed
//! channel the input is DROPPED (only bookkept, never blocking — `apply` shares
//! its call stack with every Raft group and must not stall node-wide
//! heartbeats). A dropped input will otherwise permanently diverge this
//! replica's lock table from its peers, since the lock table is a local
//! projection every replica rebuilds from the byte-identical sequencer Raft log.
//!
//! [`Scheduler::drain_catch_up`] closes that gap: it takes the earliest dropped
//! Raft index recorded for this vShard, replays the committed sequencer log
//! range through the SAME `process_scheduler_input` path the live fan-out feeds,
//! and thereby reconstructs the missed input deterministically. Replay is
//! idempotent — `process_new_txn`'s in-flight guard turns an already-in-flight
//! Txn into a no-op, and Reserve/Release re-application is a lock-manager no-op.
//!
//! One drain reads at most [`SchedulerConfig::catch_up_window`] log entries.
//!
//! [`SchedulerConfig::catch_up_window`]: super::super::config::SchedulerConfig::catch_up_window

use nodedb_cluster::calvin::SEQUENCER_GROUP_ID;
use nodedb_cluster::calvin::types::SchedulerInput;

use super::scheduler::Scheduler;

/// Result of one [`Scheduler::drain_catch_up`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) enum CatchUpDrain {
    /// Nothing is left to replay now. No catch-up is armed, nothing is
    /// committed at the armed index yet, the log read failed and the entry
    /// stays armed for a later tick, or the armed range is fully replayed.
    Settled,
    /// The drain stopped before the committed index: the window filled or
    /// the intake gate closed. Catch-up stays armed at the first unprocessed
    /// index, and the next drain can resume at once.
    Remaining,
}

impl Scheduler {
    /// Replay any sequencer-fan-out inputs dropped on this replica.
    ///
    /// Run on the periodic stall tick. O(1) in the common case (no pending
    /// catch-up → one map probe and return).
    ///
    /// Reads and replays at most `catch_up_window` log entries from the armed
    /// index. Stops feeding at the first input after which the intake gate is
    /// closed.
    ///
    /// # Lock discipline (deadlock-safety)
    ///
    /// The two shared mutexes — the sequencer state machine and MultiRaft — are
    /// each acquired in an ISOLATED scope and NEVER nested. The Raft apply loop
    /// holds the SM lock while fanning out but never takes MultiRaft underneath
    /// it; this drain takes them strictly one-at-a-time (SM → release → MultiRaft
    /// → release → SM → release), so the two paths can never form a lock cycle.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn drain_catch_up(
        &mut self,
    ) -> CatchUpDrain {
        // 1. SM-lock scope: PEEK the earliest armed index for this vShard.
        //    `None` (the common case) means no catch-up is pending — return O(1).
        //    Otherwise pair it with the committed-index watermark as the replay
        //    upper bound. We PEEK rather than TAKE: the entry is cleared only
        //    after a confirmed replay (step 4), so a tick that cannot complete
        //    the replay (committed index not yet known, transient log-read
        //    fault) leaves the catch-up armed for the next tick instead of
        //    silently dropping it. The same scope asks how far the replay
        //    cache already holds the window decoded. Release the SM lock before
        //    the MultiRaft read.
        let window = self.config.catch_up_window.max(1);
        let (lo, hi, end, kept_through) = {
            let sm = self
                .sequencer_state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let Some(lo) = sm.peek_catch_up_from(self.vshard_id) else {
                return CatchUpDrain::Settled;
            };
            let Some(hi) = sm.current_committed_index() else {
                // Armed but nothing applied yet — leave it armed and retry once
                // an entry is applied and `hi` is known.
                return CatchUpDrain::Settled;
            };
            if lo > hi {
                // Armed ahead of the committed watermark (e.g. spawn-armed from
                // the first available index before any entry applied on this
                // replica). Nothing to replay yet; stay armed.
                return CatchUpDrain::Settled;
            }
            // Last index this drain replays: the window end, capped at `hi`.
            let end = lo.saturating_add(window - 1).min(hi);
            (lo, hi, end, sm.replay_kept_through(lo, end))
        };

        // 2. MultiRaft-lock scope: read the committed sequencer log from the
        //    first index the replay cache lacks. No SM lock is held here (see
        //    the lock-discipline note above). The read runs under the
        //    MultiRaft lock alone; the result is handled after the lock drops.
        let read_from = kept_through.map_or(Some(lo), |kept| {
            kept.checked_add(1).filter(|&next| next <= end)
        });
        let read = match read_from {
            Some(read_from) => self
                .multi_raft
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .read_committed_entries(SEQUENCER_GROUP_ID, read_from, end),
            None => Ok(Vec::new()),
        };
        let entries = {
            match read {
                Ok(entries) => entries,
                Err(nodedb_cluster::error::ClusterError::Raft(
                    nodedb_raft::RaftError::LogCompacted { .. },
                )) => {
                    // The armed index is below the retained log: an input
                    // this replica never applied is gone, and only a
                    // data-group snapshot brings the vShard's Calvin state
                    // back. The compaction floor keeps every armed index, so
                    // the log reached this node compacted already: a
                    // sequencer snapshot installed under the armed index.
                    self.metrics.record_catch_up_log_compacted();
                    tracing::error!(
                        vshard = self.vshard_id,
                        lo,
                        "calvin catch-up: the sequencer log no longer holds the armed index; \
                         the vShard's data group takes a snapshot"
                    );
                    self.lose_calvin_base();
                    self.sequencer_state_machine
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clear_catch_up_up_to(self.vshard_id, hi);
                    return CatchUpDrain::Settled;
                }
                Err(e) => {
                    // Transient infra fault (e.g. group transiently absent).
                    // Leave the catch-up ARMED (we peeked, did not take) so a
                    // later drain retries it. Surface it rather than swallow.
                    tracing::warn!(
                        vshard = self.vshard_id,
                        lo,
                        end,
                        error = %e,
                        "calvin catch-up: failed to read committed sequencer entries"
                    );
                    return CatchUpDrain::Settled;
                }
            }
        };

        // 3. SM-lock scope: project the window into this vShard's
        //    `SchedulerInput` stream, each input with the Raft index it came
        //    from. The replay cache decodes each entry once per node, so a
        //    vShard the entry does not target pays no decode. `None` means
        //    the cache evicted an index of the window after step 1: the
        //    catch-up stays armed, and the next drain reads it again.
        let inputs: Vec<(u64, SchedulerInput)> = {
            let sm = self
                .sequencer_state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            match sm.replay_window_for_vshard(&entries, self.vshard_id, lo, end) {
                Some(inputs) => inputs,
                None => return CatchUpDrain::Remaining,
            }
        };

        // 4. Feed each replayed input through the SAME live processing path — no
        //    lock held. Determinism: identical inputs through identical code.
        //    The in-flight guard makes an overlapping already-in-flight Txn a
        //    no-op; Reserve/Release re-application is idempotent.
        //
        //    An input after which the intake gate is closed stops the feed: a
        //    dispatch deferred at capacity, or a full in-flight backlog. The
        //    next drain resumes at the first input not yet processed.
        let mut replayed: u64 = 0;
        let mut resume_from: Option<u64> = None;
        // The replayed transactions, which the sequencer log keeps until
        // this scheduler made them durable.
        let mut received: Vec<(u64, u64, u32)> = Vec::new();
        let mut feed = inputs.into_iter().peekable();
        while let Some((index, input)) = feed.next() {
            if let SchedulerInput::Txn(txn) = &input {
                received.push((index, txn.epoch, txn.position));
            }
            self.process_scheduler_input(input);
            replayed += 1;
            if self.intake_closure().is_some() {
                resume_from = feed.peek().map(|(index, _)| *index);
                break;
            }
        }
        // A window that ends before `hi` resumes at the first index past it.
        let resume_from = resume_from.or(end.checked_add(1).filter(|&next| next <= hi));

        {
            let mut sm = self
                .sequencer_state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for (index, epoch, position) in received {
                sm.note_replayed_txn(index, self.vshard_id, epoch, position);
            }
            match resume_from {
                // Stopped early: re-arm exactly at the first unprocessed input's
                // index. The arm widens the range to `next`, and the clear
                // below it moves the start forward. The vShard stays armed
                // throughout, so the replay cache keeps the entries from
                // `next`. Both run under one SM lock.
                Some(next) => {
                    sm.arm_catch_up_from(self.vshard_id, next);
                    if let Some(below) = next.checked_sub(1) {
                        sm.clear_catch_up_up_to(self.vshard_id, below);
                    }
                }
                // Replay of `lo ..= hi` is complete (`end == hi` here): clear
                // the armed catch-up, but only up to `hi` — a concurrent drop
                // recorded at an index `> hi` while this replay ran is
                // preserved for the next drain. This is the CONFIRM step the
                // peek-not-take at the top defers to; a transient failure
                // above returned early and left the entry armed.
                None => sm.clear_catch_up_up_to(self.vshard_id, hi),
            }
        }

        if replayed > 0 {
            self.metrics.record_catch_up_replayed(replayed);
            tracing::info!(
                vshard = self.vshard_id,
                lo,
                end,
                hi,
                replayed,
                "calvin catch-up: replayed dropped sequencer inputs from committed log"
            );
        }
        if resume_from.is_some() {
            CatchUpDrain::Remaining
        } else {
            CatchUpDrain::Settled
        }
    }
}

// ── Catch-up drain + in-flight guard (sequencer fan-out reliability) ────────
#[cfg(test)]
#[path = "catch_up_tests.rs"]
mod tests;
