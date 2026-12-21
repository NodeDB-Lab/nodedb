// SPDX-License-Identifier: BUSL-1.1

//! Take the `RETURNING` images a stage response carries onto the staged txn.
//!
//! A successful static or active stage answers with the images of every
//! local `RETURNING` plan. The leader keys them by plan index on the txn's
//! [`PendingTxn`](super::super::types::PendingTxn), where the vote reads them.

use super::scheduler::Scheduler;
use crate::bridge::envelope::{Response, Status};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::data::executor::response_codec::StagedReturningImages;

impl Scheduler {
    /// Take the images `response`, the answer to `txn_id`'s stage, carries.
    /// A refused stage carries none.
    ///
    /// Images the scheduler cannot read leave the slice failed. The txn then
    /// votes abort with an internal refusal.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn absorb_stage_images(
        &mut self,
        txn_id: TxnId,
        response: &Response,
    ) {
        if response.status != Status::Ok || response.payload.is_empty() {
            return;
        }
        let Some(pending) = self.pending.get_mut(&txn_id) else {
            return;
        };
        let absorbed = zerompk::from_msgpack::<StagedReturningImages>(response.payload.as_bytes())
            .map_err(|e| format!("the images do not decode: {e}"))
            .and_then(|images| pending.returning.absorb(images));
        if let Err(error) = absorbed {
            self.metrics.record_executor_error();
            tracing::warn!(
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                %error,
                "calvin: stage RETURNING images are unreadable; the vote is an abort"
            );
            pending.returning.failed = Some(format!("stage RETURNING images: {error}"));
        }
    }
}

#[cfg(test)]
#[path = "stage_images_tests.rs"]
mod tests;
