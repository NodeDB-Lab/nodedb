// SPDX-License-Identifier: BUSL-1.1

//! Hold a sequenced transaction until this node's catalog reached the one
//! its coordinator planned it against.
//!
//! The sequencer group and the metadata group apply on independent loops.
//! Without this hold, a replica can run a transaction that writes a
//! collection before it applied that collection's creation: the write lands
//! on an unregistered collection, and the creation's storage clear then
//! erases it. The coordinator stamps its applied metadata index on the class
//! (`TxClass::metadata_floor`).
//!
//! A held transaction closes the intake gate, so every later input waits
//! behind it. The processing order stays the log order on every replica.
//!
//! The wait has no deadline, like the data-group hold: applying the txn
//! earlier breaks the order the hold keeps. It ends without applying only when
//! the metadata group left this node. That cause is local to this replica, so
//! no replica can abort the txn in a way the others reach too. The scheduler
//! halts instead and never marks the position applied: the txn replays from
//! the sequencer log on the next boot, and the other replicas apply it as
//! usual. The originator's completion comes from the sequencer group, which
//! this replica's halt does not block.

use std::time::{Duration, Instant};

use nodedb_cluster::METADATA_GROUP_ID;
use nodedb_cluster::calvin::types::SequencedTxn;
use tracing::warn;

use super::halt::{HaltReason, HaltStep};
use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

/// How often the run loop re-checks a held transaction's floor.
pub(in crate::control::cluster::calvin::scheduler::driver::core) const HOLD_POLL: Duration =
    Duration::from_millis(10);

/// How often a hold that still waits logs a warning.
const HOLD_WARN_EVERY: Duration = Duration::from_secs(5);

/// A sequenced transaction waiting for this node's metadata apply.
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct MetadataHold {
    txn: SequencedTxn,
    // no-determinism: only paces the warning log.
    warned_at: Instant,
}

impl Scheduler {
    /// Whether this node's metadata apply is below `txn`'s floor.
    fn metadata_floor_unreached(&self, txn: &SequencedTxn) -> bool {
        let floor = txn.tx_class.metadata_floor;
        floor != 0
            && self
                .shared
                .applied_index_watcher(METADATA_GROUP_ID)
                .current()
                < floor
    }

    /// Process `txn` now, or hold it until this node's metadata apply
    /// reaches its floor.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn process_or_hold_for_metadata(
        &mut self,
        txn: SequencedTxn,
    ) {
        if self.metadata_floor_unreached(&txn) {
            self.metadata_hold = Some(MetadataHold {
                txn,
                // no-determinism: only paces the warning log.
                warned_at: Instant::now(),
            });
            return;
        }
        self.process_new_txn(txn);
    }

    /// Process the held transaction once its floor is reached.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn resume_metadata_hold(
        &mut self,
    ) {
        let Some(mut hold) = self.metadata_hold.take() else {
            return;
        };
        if !self.metadata_floor_unreached(&hold.txn) {
            self.process_new_txn(hold.txn);
            return;
        }
        let watcher = self.shared.applied_index_watcher(METADATA_GROUP_ID);
        if watcher.is_closed() {
            let floor = hold.txn.tx_class.metadata_floor;
            self.halt_apply(
                TxnId::new(hold.txn.epoch, hold.txn.position),
                HaltReason::MetadataGroupGone,
                HaltStep::MetadataHold,
                format!(
                    "the metadata group left this node at applied index {} before it \
                     reached the txn's floor {floor}; the txn stays unapplied and replays \
                     on the next boot",
                    watcher.current()
                ),
            );
            return;
        }
        if hold.warned_at.elapsed() >= HOLD_WARN_EVERY {
            warn!(
                vshard_id = self.vshard_id,
                epoch = hold.txn.epoch,
                position = hold.txn.position,
                metadata_floor = hold.txn.tx_class.metadata_floor,
                metadata_applied = self
                    .shared
                    .applied_index_watcher(METADATA_GROUP_ID)
                    .current(),
                "a sequenced txn waits for this node's metadata apply to reach the catalog \
                 its coordinator planned it against"
            );
            // no-determinism: only paces the warning log.
            hold.warned_at = Instant::now();
        }
        self.metadata_hold = Some(hold);
    }

    /// Whether a transaction waits for this node's metadata apply.
    pub fn holds_for_metadata(&self) -> bool {
        self.metadata_hold.is_some()
    }
}

#[cfg(test)]
#[path = "metadata_hold_tests.rs"]
mod tests;
