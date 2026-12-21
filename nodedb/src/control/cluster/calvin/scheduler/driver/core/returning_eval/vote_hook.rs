// SPDX-License-Identifier: BUSL-1.1

//! Hold a staged txn's commit vote for its `RETURNING` evaluation.
//!
//! A slice that would vote commit and holds a plan its contract names runs
//! the evaluation first, in rounds (see [`super::rounds`]). The evaluation
//! can wait on a sequence range reservation, so it runs on a blocking
//! thread, and the scheduler loop goes on meanwhile. The txn stays `Staged`
//! with its locks until the last round is stored, so a later txn that
//! needs one of its keys still waits behind it. A failed evaluation votes
//! abort with its refusal. A finished round is proposed as the slice's
//! frozen-reply entry (see [`super::frozen_entry`]). Once the stored reply
//! holds the round, the leader sends its sequence changes on and starts the
//! next round, or votes commit after the last.
//!
//! A slice whose stored reply already holds every local plan, from an
//! earlier stage or an earlier leader, sends its changes and votes commit
//! at once. It evaluates nothing.

use super::super::scheduler::Scheduler;
use super::super::staged_vote::StagedVote;
use super::evals::Evaluated;
use super::evaluate::{ReturningRefusal, evaluate};
use super::rounds::{ReturningGate, Round};
use crate::control::cluster::calvin::refusal::encode_refusal_with_sequences;
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Hold `txn_id`'s commit vote for its `RETURNING` evaluation.
    ///
    /// Returns `false` when the vote waits for nothing. Returns `true` once
    /// this method owns the vote: the evaluation runs or waits, or the slice
    /// already voted.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn hold_vote_for_returning(
        &mut self,
        txn_id: TxnId,
    ) -> bool {
        let gate = self.returning_gate(txn_id);
        if matches!(gate, ReturningGate::Open) {
            return false;
        }
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.returning.holds_vote = true;
        }
        self.act_on_gate(txn_id, gate);
        true
    }

    /// Take the next step of `txn_id`'s evaluation, when its vote waits for
    /// one: no round in flight and no round's entry owed. Runs after a
    /// round is stored, and after the barrier log took entries of the txn.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn advance_returning(
        &mut self,
        txn_id: TxnId,
    ) {
        let awaits = self.pending.get(&txn_id).is_some_and(|pending| {
            pending.commit_state == CommitState::Staged
                && pending.returning.holds_vote
                && pending.returning.evaluating.is_none()
                && pending.returning.frozen_entry.is_none()
        });
        if !awaits {
            return;
        }
        let gate = self.returning_gate(txn_id);
        self.act_on_gate(txn_id, gate);
    }

    /// Whether `txn_id`'s vote waits for another participant's sequence
    /// changes.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn waits_for_sequences(
        &self,
        txn_id: TxnId,
    ) -> bool {
        self.pending.get(&txn_id).is_some_and(|pending| {
            pending.commit_state == CommitState::Staged
                && pending.returning.holds_vote
                && pending.returning.wait_due.is_some()
        })
    }

    /// Act on `gate`, what `txn_id`'s held vote waits for.
    fn act_on_gate(&mut self, txn_id: TxnId, gate: ReturningGate) {
        match gate {
            // Nothing more holds the vote.
            ReturningGate::Open => {
                self.clear_wait(txn_id);
                self.cast_staged_vote(txn_id, StagedVote::Commit, None);
            }
            ReturningGate::Stored(stored) => {
                self.clear_wait(txn_id);
                self.send_sequence_effects(txn_id, &stored);
                self.cast_staged_vote(txn_id, StagedVote::Commit, None);
            }
            ReturningGate::Evaluate(round) => {
                self.clear_wait(txn_id);
                if let Some(stored) = &round.stored {
                    self.send_sequence_effects(txn_id, stored);
                }
                self.spawn_returning_eval(txn_id, round);
            }
            ReturningGate::Wait { stored } => {
                if let Some(stored) = &stored {
                    self.send_sequence_effects(txn_id, stored);
                }
                let due = self.config.passive_timeout();
                if let Some(pending) = self.pending.get_mut(&txn_id) {
                    // no-determinism: the leader's clock decides only when it proposes the timeout entry.
                    let now = std::time::Instant::now();
                    pending.returning.wait_due.get_or_insert(now + due);
                }
            }
            ReturningGate::Refuse(refusal) => {
                self.clear_wait(txn_id);
                self.vote_refused(txn_id, refusal);
            }
        }
    }

    fn clear_wait(&mut self, txn_id: TxnId) {
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.returning.wait_due = None;
        }
    }

    /// Run `round` on a blocking thread. Its result returns to the loop as
    /// an [`Evaluated`].
    fn spawn_returning_eval(&mut self, txn_id: TxnId, round: Round) {
        let Round { job, stored, plans } = round;
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.vote_refused(
                txn_id,
                ReturningRefusal::internal(
                    "calvin RETURNING: the evaluation needs a Tokio runtime".to_owned(),
                ),
            );
            return;
        };
        let seq = self.returning_evals.next_seq();
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.returning.evaluating = Some(seq);
        }
        let base: std::collections::BTreeSet<u32> = stored
            .iter()
            .flat_map(|reply| &reply.plans)
            .map(|plan| plan.plan_index)
            .collect();
        let sender = self.returning_evals.sender();
        let vshard_id = self.vshard_id;
        handle.spawn(async move {
            let outcome = match tokio::task::spawn_blocking(move || evaluate(job)).await {
                Ok(outcome) => outcome,
                Err(error) => Err(ReturningRefusal::internal(format!(
                    "calvin RETURNING: the evaluation stopped: {error}"
                ))),
            };
            if sender
                .send(Evaluated {
                    txn_id,
                    seq,
                    outcome,
                    base,
                    round: plans,
                })
                .is_err()
            {
                tracing::debug!(
                    vshard_id,
                    epoch = txn_id.epoch,
                    position = txn_id.position,
                    "calvin: the scheduler left before its RETURNING evaluation finished"
                );
            }
        });
    }

    /// Cast the vote a finished evaluation decides. A result for a txn that
    /// left `Staged`, or for an evaluation it no longer waits for, changes
    /// nothing.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn finish_returning_eval(
        &mut self,
        evaluated: Evaluated,
    ) {
        let Evaluated {
            txn_id,
            seq,
            outcome,
            base,
            round,
        } = evaluated;
        let Some(pending) = self.pending.get_mut(&txn_id) else {
            return;
        };
        if pending.commit_state != CommitState::Staged || pending.returning.evaluating != Some(seq)
        {
            return;
        }
        pending.returning.evaluating = None;
        match outcome {
            Ok(frozen) => {
                pending.returning.frozen = frozen;
                self.propose_frozen_reply(txn_id, base, round);
            }
            Err(refusal) => self.vote_refused(txn_id, refusal),
        }
    }

    /// Vote abort for `txn_id` with `refusal`, its code and the sequence
    /// results it drew. A refusal with no wire form still votes abort, with
    /// no refusal.
    pub(super) fn vote_refused(&mut self, txn_id: TxnId, refusal: ReturningRefusal) {
        tracing::warn!(
            vshard_id = self.vshard_id,
            epoch = txn_id.epoch,
            position = txn_id.position,
            detail = %refusal.detail,
            "calvin: the RETURNING evaluation refuses the slice; voting abort"
        );
        let encoded = if !refusal.reported {
            // The verdict reports the cause this refusal follows.
            None
        } else {
            match encode_refusal_with_sequences(&refusal.code, refusal.sequences.as_ref()) {
                Ok(bytes) => Some(bytes),
                Err(error) => {
                    tracing::warn!(
                        vshard_id = self.vshard_id,
                        epoch = txn_id.epoch,
                        position = txn_id.position,
                        %error,
                        "calvin: the RETURNING refusal has no wire form; voting abort without it"
                    );
                    None
                }
            }
        };
        self.cast_staged_vote(
            txn_id,
            StagedVote::ParticipantError { refusal: encoded },
            Some(refusal.detail),
        );
    }

    /// Wait for one evaluation and cast its vote.
    #[cfg(test)]
    pub(in crate::control::cluster::calvin::scheduler::driver::core) async fn settle_returning_eval(
        &mut self,
    ) {
        if let Some(evaluated) = self.returning_evals.recv().await {
            self.finish_returning_eval(evaluated);
        }
    }
}

#[cfg(test)]
#[path = "vote_hook_tests.rs"]
mod tests;
