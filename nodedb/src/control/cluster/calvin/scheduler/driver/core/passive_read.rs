// SPDX-License-Identifier: BUSL-1.1

//! A dependent-read txn on the data-group leader of one of its vShards.
//!
//! The vShard's role in the txn decides the route:
//!
//! - passive (the txn reads rows here): the leader dispatches
//!   `MetaOp::CalvinExecutePassive` under the txn's locks, and proposes the
//!   values it returns to the data group of every active vShard;
//! - active (the write set names this vShard): the leader opens the
//!   dependent-read barrier, once its own passive read answered when the
//!   vShard is passive too;
//! - neither: a read-set participant, staged as a static slice.
//!
//! A passive-only vShard writes nothing. Its read answer is its vote: a
//! successful read votes commit, a failed one votes abort with the read's
//! error as its refusal.
//!
//! A failed read also sends its refusal to every active vShard, through the
//! same log entry a read result travels in. Each active barrier then votes
//! abort at once: the verdict needs every participant's vote, and the
//! barrier holds the active vote until its passive reads arrive.

use std::sync::Arc;
use std::time::Instant;

use nodedb_cluster::calvin::AbortReason;
use nodedb_cluster::calvin::types::SequencedTxn;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::MetaOp;

use super::deferred::{DispatchOutcome, DispatchStep};
use super::halt::error_response_text;
use super::propose::{CalvinReadResultProposal, propose_calvin_read_result};
use super::scheduler::Scheduler;
use super::staged_vote::staged_commit_vote;
use crate::bridge::envelope::{Response, Status};
use crate::control::cluster::calvin::scheduler::driver::types::{CommitState, PendingTxn};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

/// This vShard's role in a dependent-read txn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DependentRole {
    /// The txn reads rows on this vShard.
    passive: bool,
    /// The txn's write set names this vShard.
    active: bool,
}

impl Scheduler {
    /// Route a granted dependent-read txn on this leader by the vShard's
    /// role in it.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn route_dependent(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
    ) {
        match self.dependent_role(&txn) {
            DependentRole { passive: true, .. } => {
                self.dispatch_passive_read(txn, txn_id, lock_owner);
            }
            DependentRole {
                passive: false,
                active: true,
            } => self.insert_dependent_barrier(txn, txn_id, lock_owner),
            DependentRole {
                passive: false,
                active: false,
            } => self.dispatch_txn(txn, txn_id, lock_owner),
        }
    }

    /// This vShard's role in dependent-read txn `txn`.
    fn dependent_role(&self, txn: &SequencedTxn) -> DependentRole {
        let passive = txn
            .tx_class
            .dependent_reads
            .as_ref()
            .is_some_and(|spec| spec.passive_reads.contains_key(&self.vshard_id));
        let active = txn
            .tx_class
            .active_vshards()
            .binary_search(&self.vshard_id)
            .is_ok();
        DependentRole { passive, active }
    }

    /// Dispatch the passive read of `txn` on this vShard, and hold the txn
    /// in [`CommitState::ReadingPassive`] until it answers.
    fn dispatch_passive_read(&mut self, txn: SequencedTxn, txn_id: TxnId, lock_owner: TxnId) {
        let keys_to_read = txn
            .tx_class
            .dependent_reads
            .as_ref()
            .and_then(|spec| spec.passive_reads.get(&self.vshard_id))
            .cloned()
            .unwrap_or_default();
        let tenant_id = txn.tx_class.tenant_id;
        let database_id = txn.tx_class.database_id;
        let plan = PhysicalPlan::Meta(MetaOp::CalvinExecutePassive {
            epoch: txn_id.epoch,
            position: txn_id.position,
            tenant_id,
            keys_to_read,
        });
        let request_id = self.next_request_id();
        // A passive read writes nothing, so it carries no pins.
        let request = self.build_exempt_request(request_id, tenant_id, database_id, plan, None);
        // A passive-only vShard votes on its read, so it checks the
        // collections the txn names as a stage does.
        let (superseded, gates) = self.check_incarnations(&txn.tx_class);
        // The slice's own scope: a vShard that is passive and active writes
        // here, whatever step the txn is at.
        let scope = self.local_slice_scope(&txn, txn_id);
        self.pending.insert(
            txn_id,
            PendingTxn {
                txn,
                lock_owner,
                // no-determinism: dispatch time is observability only.
                dispatch_time: Instant::now(),
                has_primary_write: false,
                raises_write_mark: false,
                has_returning: false,
                commit_state: CommitState::ReadingPassive,
                // The dispatch below records its request.
                awaiting: None,
                verdict_deadline: None,
                stage_error: None,
                scope,
                redo: None,
                superseded,
                gates,
                ungated: false,
                returning: Default::default(),
            },
        );
        self.absorb_buffered_reads(txn_id);
        if let DispatchOutcome::Failed(error) =
            self.dispatch_sequenced(txn_id, DispatchStep::ReadPassive, request)
        {
            self.fail_dispatch_step(txn_id, DispatchStep::ReadPassive, error);
        }
    }

    /// Act on the answer of `txn_id`'s passive read: propose the values to
    /// every active vShard, then vote on them on a passive-only vShard, or
    /// open the barrier on an active one.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn finish_passive_read(
        &mut self,
        txn_id: TxnId,
        response: &Response,
    ) {
        let Some(role) = self
            .pending
            .get(&txn_id)
            .map(|pending| self.dependent_role(&pending.txn))
        else {
            return;
        };
        let read = response.status == Status::Ok;
        if read {
            self.propose_read_results(txn_id, response.payload.to_vec(), false);
        } else {
            self.propose_read_results(txn_id, Vec::new(), true);
        }
        if !role.active {
            // A passive-only vShard writes nothing: its read answer carries
            // its vote, and a COMMIT verdict drops the empty slice.
            self.resolve_staged_commit(txn_id, response);
            return;
        }
        // The read's own error is this vShard's refusal. A response no
        // vote can be read from halts, as a passive-only vShard's does.
        let cause = if read {
            None
        } else {
            match staged_commit_vote(response) {
                Ok(vote) => Some(
                    vote.abort_cause()
                        .unwrap_or_else(|| AbortReason::ParticipantError.into()),
                ),
                Err(_) => {
                    self.resolve_staged_commit(txn_id, response);
                    return;
                }
            }
        };
        let Some(pending) = self.pending.remove(&txn_id) else {
            return;
        };
        match cause {
            None => self.insert_dependent_barrier(pending.txn, txn_id, pending.lock_owner),
            Some(cause) => self.park_unstaged_with(
                pending.txn,
                txn_id,
                pending.lock_owner,
                cause,
                error_response_text("passive read", response),
            ),
        }
    }

    /// Propose `values`, this vShard's passive read of `txn_id`, or the
    /// refusal of a failed read, to the data group of every active vShard of
    /// the txn. Each proposal runs on its own task until
    /// `config.passive_timeout()` passes.
    fn propose_read_results(&self, txn_id: TxnId, values: Vec<u8>, refused: bool) {
        let Some(pending) = self.pending.get(&txn_id) else {
            return;
        };
        let tx_class = &pending.txn.tx_class;
        let targets = tx_class.active_vshards().to_vec();
        #[cfg(feature = "failpoints")]
        let gates: Vec<String> = tx_class
            .dependent_reads
            .as_ref()
            .and_then(|spec| spec.passive_reads.get(&self.vshard_id))
            .map(|keys| {
                keys.iter()
                    .map(|key| {
                        format!(
                            "calvin::before_read_result_propose::{}",
                            key.engine_key.collection()
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        let budget = self.config.passive_timeout();
        for target_vshard in targets {
            let proposal = CalvinReadResultProposal {
                target_vshard,
                epoch: txn_id.epoch,
                position: txn_id.position,
                tenant_id: tx_class.tenant_id,
                database_id: tx_class.database_id,
                passive_vshard: self.vshard_id,
                values: values.clone(),
                refused,
            };
            let state = Arc::downgrade(&self.shared);
            #[cfg(feature = "failpoints")]
            let gates = gates.clone();
            #[cfg(feature = "failpoints")]
            let fail_scope = crate::fail_point::FailScope::Node(self.shared.node_id);
            tokio::spawn(async move {
                #[cfg(feature = "failpoints")]
                for gate in &gates {
                    crate::control::fail_gate::wait(fail_scope, gate).await;
                }
                // no-determinism: the proposal's retry budget is liveness only; the log order decides the result.
                let deadline = tokio::time::Instant::now() + budget;
                if let Err(error) = propose_calvin_read_result(state, proposal, deadline).await {
                    tracing::warn!(
                        target_vshard,
                        epoch = txn_id.epoch,
                        position = txn_id.position,
                        %error,
                        "calvin: passive read result not proposed before its deadline; \
                         the active barrier's timeout entry ends the txn"
                    );
                }
            });
        }
    }
}

#[cfg(test)]
#[path = "passive_read_tests.rs"]
mod tests;
