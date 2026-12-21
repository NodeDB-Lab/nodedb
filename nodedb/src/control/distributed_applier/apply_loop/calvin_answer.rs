// SPDX-License-Identifier: BUSL-1.1

//! The answer an installed Calvin slice that holds a `RETURNING` contract
//! gives its coordinator.
//!
//! A slice of the contract voted commit only once its frozen reply was
//! stored, and that entry precedes the slice's redo in the log. So every
//! replica holds the reply when the redo installs, and a slice with no
//! stored reply holds no plan of the contract.
//!
//! - A redo whose reply is `CalvinReplySpec::Frozen` answers the stored
//!   reply's encoded `CalvinFrozenReply`. No replica evaluates again.
//! - Any other redo answers what its install answered.

use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::control::cluster::calvin::scheduler::frozen_replies;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::state::SharedState;
use crate::wal::CalvinPositionId;

/// The installed slice an answer is for.
pub(super) struct AnsweredSlice {
    pub at: CalvinPositionId,
    /// The slice answers rows, not a count.
    pub returning: bool,
    /// The redo answers the slice's stored frozen reply.
    pub frozen: bool,
}

/// `reply`, the install's answer for `slice`, as the coordinator reads it.
/// A frozen reply this replica cannot read leaves the install `Ok` with the
/// error in `error_code`: the record installed.
pub(super) fn contract_answer(
    state: &SharedState,
    slice: AnsweredSlice,
    mut reply: Response,
) -> Response {
    // A mirror's position names no txn of this cluster, and a reply that
    // failed keeps its error.
    if slice.at.mirror_database.is_some()
        || !slice.returning
        || !slice.frozen
        || reply.status != Status::Ok
        || reply.error_code.is_some()
    {
        return reply;
    }
    let txn = TxnId::new(slice.at.epoch, slice.at.position);
    let vshard_id = slice.at.vshard;
    let stored = match frozen_replies::load(state.credentials.catalog(), vshard_id, txn) {
        Ok(stored) => stored,
        Err(e) => {
            crate::diag::calvin_frozen_reply_store_failed(
                vshard_id,
                Some((txn.epoch, txn.position)),
                "load",
                &e,
            );
            reply.error_code = Some(Box::new(ErrorCode::Internal {
                detail: format!("calvin RETURNING: the frozen reply does not read: {e}"),
            }));
            return reply;
        }
    };
    let Some(frozen) = stored else {
        reply.error_code = Some(Box::new(ErrorCode::Internal {
            detail: format!(
                "calvin RETURNING: the frozen reply of txn ({}, {}) on vShard {vshard_id} \
                 is not stored on this replica",
                txn.epoch, txn.position
            ),
        }));
        return reply;
    };
    match frozen.to_bytes() {
        Ok(bytes) => reply.payload = Payload::from_vec(bytes),
        Err(e) => reply.error_code = Some(Box::new(ErrorCode::from(e))),
    }
    reply
}

#[cfg(test)]
#[path = "calvin_answer_tests.rs"]
mod tests;
