// SPDX-License-Identifier: BUSL-1.1

//! A transaction the leader cannot stage: its plans are rejected, or its
//! dependent reads never arrived.
//!
//! The txn still takes the commit barrier. It enters `pending`, holds its
//! locks, and owes an abort vote. At the abort verdict it drops like any
//! staged txn: it proposes its `CompletionAck`, releases its locks, and only
//! then marks its position applied. A follower rejects the same plans and
//! holds the txn `Following` for the same verdict.

use std::time::Instant;

use tracing::error;

use nodedb_cluster::calvin::types::SequencedTxn;
use nodedb_cluster::calvin::{AbortCause, AbortReason};

use super::super::owed::SchedulerProposal;
use super::super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::driver::types::{
    CommitState, PendingTxn, SliceScope,
};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Park `txn` with an abort vote for plans this vShard rejects.
    ///
    /// Plan decode, part assembly, and plan routing read only replicated
    /// input. So every replica rejects the same plans, and the leader votes
    /// `PlanRejected`. A follower owes no vote: it holds the txn for the
    /// abort verdict.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn reject_plan(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        error: &crate::Error,
    ) {
        if !self.role.is_leader() {
            self.follow(txn, txn_id, lock_owner);
            return;
        }
        error!(
            vshard_id = self.vshard_id,
            epoch = txn_id.epoch,
            position = txn_id.position,
            error = %error,
            "calvin scheduler: plans rejected; voting abort"
        );
        self.park_unstaged(
            txn,
            txn_id,
            lock_owner,
            AbortReason::PlanRejected,
            error.to_string(),
        );
    }

    /// Park `txn`, which never staged on this replica, on the commit barrier
    /// with an abort vote for `reason`.
    ///
    /// `stage_error` stays on the pending entry. This leader holds nothing
    /// to resolve, so a COMMIT verdict restages the txn through the grant
    /// path: the plans route again, or the barrier opens again.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn park_unstaged(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        reason: AbortReason,
        stage_error: String,
    ) {
        self.park_unstaged_with(txn, txn_id, lock_owner, reason.into(), stage_error);
    }

    /// [`Self::park_unstaged`] with an abort vote for `cause`, whose refusal
    /// reaches the coordinator.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn park_unstaged_with(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        cause: AbortCause,
        stage_error: String,
    ) {
        // no-determinism: dispatch time and stall deadline are observability only; the replicated verdict decides.
        let now = Instant::now();
        self.pending.insert(
            txn_id,
            PendingTxn {
                txn,
                lock_owner,
                dispatch_time: now,
                has_primary_write: false,
                raises_write_mark: false,
                has_returning: false,
                commit_state: CommitState::AwaitingVerdict,
                awaiting: None,
                verdict_deadline: Some(now + self.config.verdict_stall_warn()),
                stage_error: Some(stage_error),
                scope: SliceScope::of_plans(&[]),
                redo: None,
                superseded: false,
                gates: Vec::new(),
                ungated: false,
                returning: Default::default(),
            },
        );
        self.propose_sequencer_entry(txn_id, SchedulerProposal::Vote { abort: Some(cause) });
        // A participant that follows this slice's `RETURNING` plans waits
        // for their sequence changes.
        self.send_sequence_refusal(txn_id);
        // The verdict can be stored already: on replay, or when a peer's
        // vote completed the tally first.
        if let Some(verdict) = self.registry.verdict(nodedb_cluster::calvin::TxnId::new(
            txn_id.epoch,
            txn_id.position,
        )) {
            self.resume_on_verdict(txn_id, verdict);
        }
    }
}

#[cfg(test)]
#[path = "unstaged_tests.rs"]
mod tests;
