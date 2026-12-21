// SPDX-License-Identifier: BUSL-1.1

//! What a committed slice's install answers to its coordinator: the local
//! applied-result sidecar entry, and the result its `CompletionAck` carries.

use crate::bridge::envelope::{Response, Status};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::state::{AckSlice, CalvinAckResult, CalvinApplyResult};

use super::scheduler::Scheduler;

impl Scheduler {
    /// Deposit a primary slice's applied `reply` into this node's sidecar,
    /// before its `CompletionAck` fires the coordinator's waiter.
    ///
    /// A multi-collection cross-shard COMMIT has many primary-write
    /// participants, each a plain affected-count write. This node's sidecar
    /// holds only the participants it hosts, so it keeps the first plain
    /// answer as the response the coordinator reshapes. The coordinator takes
    /// the statement's count from every participant's `CompletionAck`
    /// (`with_reported_results`). A slice that carries `RETURNING` keeps its
    /// own answer under its vShard, so the coordinator answers the rows of
    /// every such participant.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn deposit_reply(
        &self,
        txn_id: TxnId,
        reply: &Response,
        returning: bool,
    ) {
        let response = statement_reply(reply.clone());
        let key = nodedb_cluster::calvin::TxnId::new(txn_id.epoch, txn_id.position);
        let vshard_id = self.vshard_id;
        self.shared.calvin.apply_results.deposit_with(key, |entry| {
            deposit_into(entry.or_default(), vshard_id, response, returning);
        });
    }

    /// The result a slice's `CompletionAck` carries for its applied `reply`:
    /// the install's timeseries counts, and the rows of a RETURNING slice.
    /// The rows are bounded by the query result limit and by the ack's
    /// frame budget, whichever is lower. Every replica renders the same
    /// reply, so every replica owes the same bytes.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn ack_result_of(
        &self,
        reply: &Response,
        slice: AckSlice,
    ) -> Vec<u8> {
        let limit = self
            .shared
            .tuning
            .network
            .max_query_result_bytes
            .min(crate::control::state::ACK_ROWS_FRAME_BUDGET);
        CalvinAckResult::of(reply, slice, limit).to_bytes_or_failed()
    }
}

/// Add `vshard_id`'s applied `response` to `held`. A `RETURNING` answer
/// keeps its own place, and a second deposit of the same vShard changes
/// nothing. A plain answer folds into the plain answer held.
fn deposit_into(held: &mut CalvinApplyResult, vshard_id: u32, response: Response, returning: bool) {
    if returning {
        held.returning.entry(vshard_id).or_insert(response);
        return;
    }
    match &mut held.plain {
        Some(plain) => merge_install_counts(plain, &response),
        None => held.plain = Some(response),
    }
}

/// Fold the timeseries install counts `incoming` answers into the plain
/// answer `response`.
fn merge_install_counts(response: &mut Response, incoming: &Response) {
    if let Some(merged) = crate::engine::timeseries::install_counts::merge_count_payloads(
        response.payload.as_bytes(),
        incoming.payload.as_bytes(),
    ) {
        response.payload = crate::bridge::envelope::Payload::from_vec(merged);
    }
}

/// The response the statement drains. An install whose reply failed to
/// render answers `Ok` with the render error in `error_code`. The statement
/// reports that error.
fn statement_reply(mut response: Response) -> Response {
    if response.status == Status::Ok && response.error_code.is_some() {
        response.status = Status::Error;
        response.payload = crate::bridge::envelope::Payload::empty();
    }
    response
}

#[cfg(test)]
#[path = "apply_result_tests.rs"]
mod tests;
