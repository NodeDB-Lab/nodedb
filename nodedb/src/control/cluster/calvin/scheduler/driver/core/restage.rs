// SPDX-License-Identifier: BUSL-1.1

//! Restage of a committed txn whose stage failed on this leader.
//!
//! A COMMIT verdict reaches a leader whose own stage failed only when an
//! earlier leader of the vShard voted COMMIT first. The txn cannot drop:
//! its peers apply it. So the leader discards what the failed stage left,
//! holds the txn with its locks, and stages it again once a backoff passes.
//!
//! - A restage takes the path a promotion takes,
//!   [`Scheduler::route_granted`]: a static stage, a dependent barrier, or a
//!   plan rejection. A rejected plan or a timed-out barrier parks the txn
//!   unstaged again. That counts as one more failed stage.
//! - The verdict is known, so the restage's vote changes nothing, and its
//!   park probe resumes the txn at once. A restage that stages resolves and
//!   proposes its redo like any committed slice.
//! - A slice with a `RETURNING` contract voted commit only once its frozen
//!   reply was stored, so its restage reads the stored reply. It evaluates
//!   nothing and draws no sequence value (see `super::returning_eval`).
//! - Due restages run in sequencer order. A txn waits for every lower txn
//!   that also waits for its restage.
//! - The leader halts with `LocalStageFailed` once the restages run out. A
//!   txn whose collection is superseded cannot commit here, and halts at
//!   once.
//!
//! The backoff runs on this node's clock. It only delays a retry of a
//! decided verdict, so no replica applies anything different.

use std::sync::atomic::Ordering;
use std::time::Instant;

use tracing::{info, warn};

use super::super::types::{CommitState, PendingTxn};
use super::halt::{HaltReason, HaltStep};
use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

/// How far a committed txn is through its restages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct Restage {
    /// Restages dispatched so far.
    pub attempts: u32,
    /// When the next restage dispatches. `None` while one is in flight.
    pub due: Option<Instant>,
}

impl Scheduler {
    /// Act on a COMMIT verdict for `txn_id`, whose stage failed on this
    /// leader: hold it for a restage, or halt once it cannot commit here.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn restage_or_halt(
        &mut self,
        txn_id: TxnId,
    ) {
        let Some((superseded, stage_error)) = self.pending.get_mut(&txn_id).map(|pending| {
            pending.verdict_deadline = None;
            (
                pending.superseded,
                pending.stage_error.clone().unwrap_or_default(),
            )
        }) else {
            return;
        };
        if superseded {
            self.halt_apply(
                txn_id,
                HaltReason::LocalStageFailed,
                HaltStep::Stage,
                format!(
                    "COMMIT verdict for a txn whose collection this leader found superseded: \
                     {stage_error}"
                ),
            );
            return;
        }
        let done = self
            .restages
            .get(&txn_id)
            .map_or(0, |restage| restage.attempts);
        if done >= self.config.restage_attempts {
            self.restages.remove(&txn_id);
            self.halt_apply(
                txn_id,
                HaltReason::LocalStageFailed,
                HaltStep::Stage,
                format!(
                    "COMMIT verdict for a txn this leader failed to stage in {done} restages: \
                     {stage_error}"
                ),
            );
            return;
        }
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.commit_state = CommitState::AwaitingRestage;
            pending.awaiting = None;
            pending.stage_error = None;
        }
        let backoff = self.config.restage_backoff(done);
        // no-determinism: the restage backoff only delays a retry of a decided COMMIT verdict; it never changes what a replica applies.
        let due = Instant::now() + backoff;
        self.restages.insert(
            txn_id,
            Restage {
                attempts: done,
                due: Some(due),
            },
        );
        warn!(
            vshard_id = self.vshard_id,
            epoch = txn_id.epoch,
            position = txn_id.position,
            restages_done = done,
            backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
            error = %stage_error,
            "calvin: COMMIT verdict for a txn this leader failed to stage; staging it again \
             after the backoff"
        );
        // Clear what the failed stage left on the core. The restage reaches
        // the same core after it, in dispatch order.
        self.discard_staged(txn_id);
    }

    /// Stage again, in sequencer order, every txn whose restage backoff
    /// passed. Runs on the leader only, and not once the scheduler halted.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn restage_due(&mut self) {
        if self.restages.is_empty() || !self.role.is_leader() || self.is_apply_halted() {
            return;
        }
        // no-determinism: the restage backoff only delays a retry of a decided COMMIT verdict.
        let now = Instant::now();
        let mut due = Vec::new();
        for (txn_id, restage) in &self.restages {
            let Some(at) = restage.due else {
                continue;
            };
            // A lower txn's restage goes first. A discard that waits for
            // capacity holds its restage back, so the stage never overtakes it.
            if at > now || self.has_deferred_for(*txn_id) {
                break;
            }
            due.push(*txn_id);
        }
        for txn_id in due {
            self.restage(txn_id);
            if self.is_apply_halted() || !self.role.is_leader() {
                return;
            }
        }
    }

    /// When the run loop next wakes for a restage: the backoff end of the
    /// lowest txn that waits for its restage. `None` when no restage can
    /// run, or when one waits for capacity, which wakes the loop itself.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn next_restage_at(
        &self,
    ) -> Option<Instant> {
        if !self.role.is_leader() || self.is_apply_halted() {
            return None;
        }
        let (txn_id, at) = self
            .restages
            .iter()
            .find_map(|(txn_id, restage)| restage.due.map(|at| (*txn_id, at)))?;
        (!self.has_deferred_for(txn_id)).then_some(at)
    }

    /// Forget the restage, the barrier log and the `RETURNING` transcripts
    /// of `txn_id`, which finished.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn forget_held_state(
        &mut self,
        txn_id: TxnId,
    ) {
        self.restages.remove(&txn_id);
        self.barrier_logs.remove(&txn_id);
        self.returning_evals.forget(txn_id);
    }

    /// Stage `txn_id` again through the grant path.
    fn restage(&mut self, txn_id: TxnId) {
        let awaits = self
            .pending
            .get(&txn_id)
            .is_some_and(|pending| pending.commit_state == CommitState::AwaitingRestage);
        let Some(restage) = self.restages.get_mut(&txn_id) else {
            return;
        };
        if !awaits {
            restage.due = None;
            return;
        }
        restage.attempts = restage.attempts.saturating_add(1);
        restage.due = None;
        let attempt = restage.attempts;
        let Some(pending) = self.pending.remove(&txn_id) else {
            return;
        };
        self.metrics.record_restage();
        self.shared
            .calvin
            .counters
            .stage_restages
            .fetch_add(1, Ordering::Relaxed);
        info!(
            vshard_id = self.vshard_id,
            epoch = txn_id.epoch,
            position = txn_id.position,
            attempt,
            "calvin: staging a committed txn again"
        );
        let PendingTxn {
            txn,
            lock_owner,
            gates,
            ..
        } = pending;
        // The old gates stay held until the restage holds its own, so a
        // purge of a named collection never runs between the two.
        self.route_granted(txn, txn_id, lock_owner);
        drop(gates);
    }
}

#[cfg(test)]
#[path = "restage_tests.rs"]
mod tests;
