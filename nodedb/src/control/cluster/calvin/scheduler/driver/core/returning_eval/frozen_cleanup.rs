// SPDX-License-Identifier: BUSL-1.1

//! The removal of the stored frozen replies of finished txns.
//!
//! - A txn's finish removes its row when one is stored. The probe reads no
//!   reply bytes, and the remove is idempotent.
//! - The stall tick's sweep removes the row of every txn the applied ledger
//!   marks finished. It catches a row the apply loop stored after the
//!   finish's probe, and a row of a txn that finished on no scheduler here.

use super::super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::frozen_replies;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Remove the stored frozen reply of `txn_id`, which finished here. A
    /// failed probe or remove leaves the row, and the stall tick's sweep
    /// removes it.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn forget_frozen_reply(
        &self,
        txn_id: TxnId,
    ) {
        let catalog = self.shared.credentials.catalog();
        let removed = frozen_replies::holds(catalog, self.vshard_id, txn_id).and_then(|held| {
            if held {
                frozen_replies::remove(catalog, self.vshard_id, txn_id)
            } else {
                Ok(())
            }
        });
        if let Err(error) = removed {
            tracing::warn!(
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                %error,
                "calvin: the frozen reply of a finished txn was not removed; the stall tick's \
                 sweep removes it"
            );
            crate::diag::calvin_frozen_reply_store_failed(
                self.vshard_id,
                Some((txn_id.epoch, txn_id.position)),
                "remove",
                &error,
            );
        }
    }

    /// Remove every stored frozen reply of this vShard whose txn finished.
    /// A failed pass keeps the rows, and the next stall tick retries.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn sweep_finished_frozen_replies(
        &self,
    ) {
        if let Err(error) = frozen_replies::sweep_finished(
            self.shared.credentials.catalog(),
            self.vshard_id,
            &self.ledger,
        ) {
            tracing::warn!(
                vshard_id = self.vshard_id,
                %error,
                "calvin: the frozen replies of finished txns were not removed; retrying on \
                 the next stall tick"
            );
            crate::diag::calvin_frozen_reply_store_failed(self.vshard_id, None, "remove", &error);
        }
    }
}

#[cfg(test)]
#[path = "frozen_cleanup_tests.rs"]
mod tests;
