// SPDX-License-Identifier: BUSL-1.1

//! Resume-on-verdict, verdict-signal handling, and the stall re-probe sweep
//! for a granted Calvin transaction waiting on the cross-shard commit
//! barrier.

use std::sync::atomic::Ordering;
use std::time::Instant;

use nodedb_cluster::calvin::VerdictSignal;

use crate::control::cluster::calvin::scheduler::driver::core::deferred::{
    DispatchOutcome, DispatchStep,
};
use crate::control::cluster::calvin::scheduler::driver::core::owed::SchedulerProposal;
use crate::control::cluster::calvin::scheduler::driver::core::process::LedgerMark;
use crate::control::cluster::calvin::scheduler::driver::core::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Act on the durable GLOBAL verdict of `txn_id`.
    ///
    /// `committed` is the authoritative cross-shard verdict, never this
    /// shard's local vote.
    ///
    /// A leader's txn parked in [`CommitState::AwaitingVerdict`]:
    /// - abort: dispatch the drop of its staged state;
    /// - COMMIT for a slice with no write: drop the staged state too, since
    ///   nothing installs;
    /// - COMMIT for a write slice: resolve its staged post-images, at once,
    ///   or at its turn for a whole-collection resolve. The resolved redo is
    ///   proposed from [`Self::finish_redo_resolve`].
    ///
    /// A follower's [`CommitState::Following`] txn completes at an abort or
    /// at a COMMIT for a slice with no write: no log entry follows either.
    /// A COMMIT for a write slice waits for the slice's redo to apply.
    ///
    /// Any other state already left the barrier, so a duplicate push, probe
    /// or sweep is a no-op.
    ///
    /// A COMMIT verdict for a txn this leader failed to stage restages it
    /// (see `super::super::restage`). The txn keeps its locks and its
    /// position stays unapplied meanwhile.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn resume_on_verdict(
        &mut self,
        txn_id: TxnId,
        committed: bool,
    ) {
        // An abort verdict ends a txn still waiting at its barrier: it
        // stages nothing, and its locks free at once.
        if !committed && self.dependent_barrier.contains_key(&txn_id) {
            self.abort_open_barrier(
                txn_id,
                nodedb_cluster::calvin::AbortReason::ParticipantError,
                "an abort verdict reached the txn's open dependent-read barrier".to_owned(),
            );
            return;
        }
        // An abort verdict ends a `RETURNING` evaluation that waits for
        // another participant's sequence changes: they never come. The
        // slice votes abort, and the vote's probe drops it.
        if !committed && self.waits_for_sequences(txn_id) {
            self.advance_returning(txn_id);
            return;
        }
        let Some((state, writes)) = self
            .pending
            .get(&txn_id)
            .map(|p| (p.commit_state, p.scope.writes))
        else {
            return;
        };
        match state {
            CommitState::Following => {
                if !committed || !writes {
                    self.complete_without_entry(txn_id);
                }
            }
            CommitState::AwaitingVerdict => self.resume_parked(txn_id, committed, writes),
            CommitState::StagingParts { .. }
            | CommitState::Staged
            | CommitState::ReadingPassive
            | CommitState::AwaitingResolveTurn
            | CommitState::AwaitingRedoResolve
            | CommitState::AwaitingRedoApply { .. }
            | CommitState::AwaitingDrop
            | CommitState::AwaitingRestage => {}
        }
    }

    /// Resume a leader's txn parked on the barrier.
    fn resume_parked(&mut self, txn_id: TxnId, committed: bool, writes: bool) {
        // An earlier leader of the vShard voted COMMIT, and this leader's
        // stage failed: the txn cannot drop while its peers apply it.
        if committed
            && self
                .pending
                .get(&txn_id)
                .is_some_and(|pending| pending.stage_error.is_some())
        {
            self.restage_or_halt(txn_id);
            return;
        }
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            // No longer parked: clear the stall deadline.
            pending.verdict_deadline = None;
        }
        let counter = if committed {
            &self.shared.calvin.counters.commits_flushed
        } else {
            &self.shared.calvin.counters.commits_dropped
        };
        counter.fetch_add(1, Ordering::Relaxed);

        if !committed || !writes {
            self.drop_staged_slice(txn_id);
            return;
        }
        // A slice that truncates rows resolves at its turn, once every lower
        // txn of this vShard finished.
        let at_turn = self
            .pending
            .get(&txn_id)
            .is_some_and(|pending| pending.scope.resolve_at_turn);
        if at_turn {
            if let Some(pending) = self.pending.get_mut(&txn_id) {
                pending.commit_state = CommitState::AwaitingResolveTurn;
            }
            self.pump_resolve_turn();
            return;
        }
        self.start_resolve(txn_id);
    }

    /// Dispatch the resolve of a committed slice, and wait for its answer.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn start_resolve(
        &mut self,
        txn_id: TxnId,
    ) {
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.commit_state = CommitState::AwaitingRedoResolve;
        }
        // Sent or parked for re-send at capacity: either way the txn awaits
        // the resolve's answer.
        if let DispatchOutcome::Failed(error) = self.dispatch_calvin_resolve(txn_id) {
            self.fail_dispatch_step(txn_id, DispatchStep::Resolve, error);
        }
    }

    /// Dispatch the drop of a staged slice that ends with no log entry, and
    /// wait for its answer.
    fn drop_staged_slice(&mut self, txn_id: TxnId) {
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.commit_state = CommitState::AwaitingDrop;
        }
        if let DispatchOutcome::Failed(error) = self.dispatch_drop(txn_id, DispatchStep::Drop) {
            // Terminal refusal: the scheduler halts and holds the txn with
            // its locks and staged buffer.
            self.fail_dispatch_step(txn_id, DispatchStep::Drop, error);
        }
    }

    /// Complete `txn_id`, which ends with no log entry on this vShard. It
    /// owes an empty `CompletionAck`: the coordinator's outcome waits for
    /// every participant's.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn complete_without_entry(
        &mut self,
        txn_id: TxnId,
    ) {
        // The locks free before the ack: the ack answers the coordinator, and
        // its client's next write must not find this txn's keys held.
        self.metrics.record_completed();
        self.on_txn_complete(txn_id, LedgerMark::Terminal);
        self.propose_sequencer_entry(
            txn_id,
            SchedulerProposal::CompletionAck { result: Vec::new() },
        );
    }

    /// Handle a pushed [`VerdictSignal`] from this node's completion registry.
    ///
    /// Matches the signal to the txn by `(epoch, position)` and resumes it. A
    /// signal for a txn this scheduler does not host, or one that already
    /// resumed, is a harmless no-op.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn handle_verdict_signal(
        &mut self,
        signal: VerdictSignal,
    ) {
        let txn_id = TxnId::new(signal.epoch, signal.position);
        self.resume_on_verdict(txn_id, signal.commit);
    }

    /// Sweep parked `AwaitingVerdict` txns whose stall deadline has passed.
    ///
    /// For each stalled txn, RE-PROBE the durable verdict: if it is now known,
    /// resume (a push we dropped on a full channel, or a verdict that landed
    /// after the last probe). If it is STILL unknown, KEEP WAITING — hold locks,
    /// emit a stall metric + warning, and re-arm the deadline so the warning is
    /// rate-limited rather than per-iteration. It NEVER releases locks and NEVER
    /// unilaterally aborts: a participant cannot know whether a peer already
    /// committed, so aborting one side while a peer committed will tear
    /// the transaction. The verdict is guaranteed to arrive eventually — a
    /// post-failover leader re-aggregates the replicated votes (seeded on every
    /// replica) into the same verdict — so waiting is always the safe action.
    ///
    /// The same stall tick re-proposes this vShard's vote while it is owed
    /// (`retry_owed_sequencer_entries`). The warning names whether the vote is
    /// still owed, so a stall that waits on another participant shows apart.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn check_awaiting_verdict_stalls(
        &mut self,
    ) {
        // no-determinism: stall-detection clock drives warnings/metrics only; this path holds locks and never aborts, so it cannot affect the replicated outcome.
        let now = Instant::now();
        let stalled: Vec<TxnId> = self
            .pending
            .iter()
            .filter(|(_, p)| p.commit_state == CommitState::AwaitingVerdict)
            .filter(|(_, p)| p.verdict_deadline.is_some_and(|d| now >= d))
            .map(|(id, _)| *id)
            .collect();

        for txn_id in stalled {
            if let Some(verdict) = self.registry.verdict(nodedb_cluster::calvin::TxnId::new(
                txn_id.epoch,
                txn_id.position,
            )) {
                self.resume_on_verdict(txn_id, verdict);
                continue;
            }

            // Verdict still unknown: keep waiting, hold locks, never abort.
            self.metrics.record_verdict_stall();
            let vote_owed = self.owed.contains_key(&(
                txn_id,
                crate::control::cluster::calvin::scheduler::driver::core::owed::OwedKind::Vote,
            ));
            let missing_participants: Vec<u32> = self
                .pending
                .get(&txn_id)
                .map(|pending| {
                    let tally = self.registry.vote_tally(nodedb_cluster::calvin::TxnId::new(
                        txn_id.epoch,
                        txn_id.position,
                    ));
                    pending
                        .txn
                        .tx_class
                        .participating_vshards()
                        .iter()
                        .map(|v| v.as_u32())
                        .filter(|v| !tally.as_ref().is_some_and(|votes| votes.contains_key(v)))
                        .collect()
                })
                .unwrap_or_default();
            tracing::warn!(
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                vote_owed,
                ?missing_participants,
                "calvin: staged txn still awaiting the cross-shard verdict past its stall \
                 deadline; HOLDING locks and waiting (never aborting — a peer may have already \
                 committed). The verdict is guaranteed to arrive."
            );
            if let Some(pending) = self.pending.get_mut(&txn_id) {
                pending.verdict_deadline = Some(now + self.config.verdict_stall_warn());
            }
        }
    }
}

#[cfg(test)]
#[path = "verdict_tests.rs"]
mod tests;
