// SPDX-License-Identifier: BUSL-1.1

//! Executor-response routing for the Calvin scheduler.
//!
//! [`Scheduler::handle_completion`] is the `completion_rx` arm of the main
//! `select!` loop: it classifies each executor response (disconnect, or the
//! txn's commit-resolution state) and routes it to the matching handler.
//! Only the answer to the request a txn waits for drives it. An answer to a
//! step the txn left, after a demotion or an install from another copy, is
//! ignored.

use super::super::types::CommitState;
use super::halt::{HaltReason, HaltStep};
use super::scheduler::Scheduler;
use crate::bridge::envelope::Response;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::types::RequestId;

impl Scheduler {
    /// Process a completed executor response (or disconnected channel).
    ///
    /// Called from the `completion_rx` arm of the main `select!` loop.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn handle_completion(
        &mut self,
        txn_id: TxnId,
        request_id: RequestId,
        resp_opt: Option<Response>,
    ) {
        if !self.awaits(txn_id, request_id) {
            tracing::debug!(
                vshard_id = self.vshard_id,
                request_id = request_id.as_u64(),
                epoch = txn_id.epoch,
                position = txn_id.position,
                "calvin: executor answer to a step the txn left; ignoring"
            );
            return;
        }
        let Some(commit_state) = self.pending.get(&txn_id).map(|p| p.commit_state) else {
            return;
        };
        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.awaiting = None;
        }
        let response = match resp_opt {
            Some(r) => r,
            None => {
                // The bridge task saw the channel close before any response,
                // so the request's outcome on this replica is unknown. Hold
                // the txn unapplied and halt.
                self.metrics.record_executor_error();
                self.halt_apply(
                    txn_id,
                    HaltReason::ResponseDisconnected,
                    HaltStep::awaited_by(commit_state),
                    format!(
                        "executor response channel for request {} closed before a response",
                        request_id.as_u64()
                    ),
                );
                return;
            }
        };

        let elapsed_ms = self
            .pending
            .get(&txn_id)
            .map(|p| p.dispatch_time.elapsed().as_millis() as u64)
            .unwrap_or(0);
        self.metrics.record_executor_txn_duration_ms(elapsed_ms);

        match commit_state {
            CommitState::StagingParts { .. } => {
                self.handle_stage_part_completion(txn_id, response);
            }
            CommitState::Staged => {
                // Stage failures remain participants in the barrier:
                // `resolve_staged_commit` proposes the response's abort vote,
                // parks locally, and waits for the durable global verdict
                // before it issues a drop. A successful stage first hands
                // the txn its `RETURNING` images. Images it cannot read
                // make the vote an abort.
                self.absorb_stage_images(txn_id, &response);
                self.resolve_staged_commit(txn_id, &response);
            }
            CommitState::AwaitingRedoResolve => {
                self.finish_redo_resolve(txn_id, response);
            }
            CommitState::AwaitingDrop => {
                self.finish_drop(txn_id, &response);
            }
            CommitState::ReadingPassive => {
                self.finish_passive_read(txn_id, &response);
            }
            CommitState::Following
            | CommitState::AwaitingVerdict
            | CommitState::AwaitingResolveTurn
            | CommitState::AwaitingRedoApply { .. }
            | CommitState::AwaitingRestage => {
                // A txn in these states sends no request it waits for. A
                // recorded request names a step it left.
                tracing::warn!(
                    vshard_id = self.vshard_id,
                    request_id = request_id.as_u64(),
                    epoch = txn_id.epoch,
                    position = txn_id.position,
                    ?commit_state,
                    "calvin: executor completion for a txn with no request out; ignoring"
                );
            }
        }
    }
}

#[cfg(test)]
#[path = "completion_route_tests.rs"]
mod tests;
