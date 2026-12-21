// SPDX-License-Identifier: BUSL-1.1

//! Local commit-vote casting for a staged static Calvin transaction.

use crate::bridge::envelope::Response;
use crate::control::cluster::calvin::scheduler::driver::core::halt::{
    HaltReason, HaltStep, error_response_text,
};
use crate::control::cluster::calvin::scheduler::driver::core::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::driver::core::staged_vote::{
    StageVoteError, StagedVote, staged_commit_vote,
};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Cast this leader's commit vote for a staged transaction, then PARK it
    /// on the cross-shard commit barrier awaiting the durable GLOBAL verdict.
    /// It never self-decides commit or abort on its local vote.
    ///
    /// The staged executor response is validate-only: its `stage_vote` is this
    /// shard's local commit vote, read by [`staged_commit_vote`]. A stage
    /// response the scheduler cannot read a vote from halts apply. It never
    /// counts as a commit. The vote travels through the sequencer Raft group,
    /// which aggregates every participant's vote into one authoritative
    /// `SequencerEntry::Verdict`, applied on every replica.
    ///
    /// A commit of a slice that holds a `RETURNING` plan of the contract
    /// waits for the plan's evaluation, which casts the vote (see
    /// [`Self::hold_vote_for_returning`]). An evaluation error votes abort.
    ///
    /// [`Self::cast_staged_vote`] moves the txn to `CommitState::AwaitingVerdict` WITHOUT
    /// dispatching a resolve or drop, then immediately probes
    /// `registry.verdict(txn)`: if the verdict is already durable (replay, or a
    /// push we raced) it resumes at once via [`Self::resume_on_verdict`];
    /// otherwise it stays parked, holding locks and its staged buffer, until the
    /// verdict push, a later probe, or the stall re-probe sweep delivers the
    /// verdict.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn resolve_staged_commit(
        &mut self,
        txn_id: TxnId,
        staged_response: &Response,
    ) {
        // A staged error is always an abort vote. A response with no readable
        // vote halts: counting it as a commit will let a failed participant
        // commit after its peers received a global commit verdict.
        let superseded = self
            .pending
            .get(&txn_id)
            .is_some_and(|pending| pending.superseded);
        let vote = if superseded {
            StagedVote::CollectionSuperseded
        } else {
            match staged_commit_vote(staged_response) {
                Ok(vote) => vote,
                Err(error) => {
                    self.metrics.record_executor_error();
                    let reason = match error {
                        StageVoteError::CoreFailStopped { .. } => HaltReason::CoreFailStopped,
                        StageVoteError::Missing { .. }
                        | StageVoteError::CommitWithoutSuccess { .. }
                        | StageVoteError::RefusalUnencodable { .. } => HaltReason::StageVoteInvalid,
                    };
                    self.halt_apply(
                        txn_id,
                        reason,
                        HaltStep::Stage,
                        format!("{error}: {}", error_response_text("stage", staged_response)),
                    );
                    return;
                }
            }
        };
        // A commit waits for the slice's `RETURNING` evaluation, which
        // casts the vote once it finishes: commit, or abort with the
        // evaluation's refusal.
        if vote == StagedVote::Commit && self.hold_vote_for_returning(txn_id) {
            return;
        }
        // A superseded slice cannot commit here: its collection is gone.
        let stage_error = match vote {
            StagedVote::ParticipantError { .. } | StagedVote::PredictionDrift => {
                Some(error_response_text("stage", staged_response))
            }
            StagedVote::CollectionSuperseded => Some(
                "a collection the transaction names no longer holds its planned incarnation"
                    .to_owned(),
            ),
            StagedVote::Commit | StagedVote::SerializationConflict => None,
        };
        self.cast_staged_vote(txn_id, vote, stage_error);
    }
}

#[cfg(test)]
#[path = "vote_tests.rs"]
mod tests;
