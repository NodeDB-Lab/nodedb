// SPDX-License-Identifier: BUSL-1.1

//! The end of a staged slice that commits no log entry: an aborted txn, or a
//! committed slice with no local write. Its drop answered, so it owes an
//! empty `CompletionAck` and completes.

use crate::bridge::envelope::{Response, Status};
use crate::control::cluster::calvin::scheduler::driver::core::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::cluster::calvin::scheduler::metrics::infra_abort_reason;

impl Scheduler {
    /// Complete `txn_id` once its drop answered.
    ///
    /// A drop that did not answer `Ok` still completes the txn: no replica
    /// writes it, whatever the drop did on this core.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn finish_drop(
        &mut self,
        txn_id: TxnId,
        response: &Response,
    ) {
        if response.status != Status::Ok {
            tracing::error!(
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                error = ?response.error_code.as_deref(),
                "calvin: drop answered with an error; completing the txn, since no replica \
                 writes it"
            );
            self.metrics.record_executor_error();
            self.metrics
                .record_infra_abort(infra_abort_reason::IO_ERROR);
        }
        self.complete_without_entry(txn_id);
    }
}

#[cfg(test)]
#[path = "drop_tail_tests.rs"]
mod tests;
