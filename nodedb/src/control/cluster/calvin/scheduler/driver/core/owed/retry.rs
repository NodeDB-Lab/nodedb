// SPDX-License-Identifier: BUSL-1.1

//! Owing, proposing, and re-proposing the scheduler's sequencer entries.
//!
//! Re-proposing is safe because every entry kind applies idempotently in the
//! completion registry. A vote is stored per vShard, so a repeat overwrites
//! it with the same value, and the verdict it completes is emitted once. An
//! ack is a set insert per vShard, and the completion fires once.

use tracing::{debug, error};

use nodedb_cluster::calvin::ParticipantProgress;

use super::entry::{OwedEntry, OwedKind, SchedulerProposal};
use crate::control::cluster::calvin::scheduler::driver::core::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::driver::core::sequencer_proposer::SequencerProposer;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Owe `proposal` for `txn_id` and propose it once.
    ///
    /// The entry stays owed until this node's completion registry shows it
    /// applied. [`Self::retry_owed_sequencer_entries`] proposes it again on
    /// the stall tick until then.
    ///
    /// A vote and a `CompletionAck` answer for the vShard on every node: the
    /// first one the sequencer log holds counts. So only the vShard's
    /// data-group leader proposes them. A node that left the group leads none
    /// of it, so an entry from its stale state never enters the log. Every
    /// other replica keeps the entry owed and proposes it if it comes to lead
    /// before one applies. Which entry counts then depends on the log alone.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn propose_sequencer_entry(
        &mut self,
        txn_id: TxnId,
        proposal: SchedulerProposal,
    ) {
        let kind = proposal.kind();
        let entry = proposal.entry(txn_id, self.vshard_id, self.shared.node_id);
        let bytes = match zerompk::to_msgpack_vec(&entry) {
            Ok(bytes) => bytes,
            Err(e) => {
                error!(
                    vshard_id = self.vshard_id,
                    epoch = txn_id.epoch,
                    position = txn_id.position,
                    kind = kind.label(),
                    error = %e,
                    "calvin: failed to encode a sequencer entry; it cannot be proposed",
                );
                return;
            }
        };
        let entry_seen = self.participant_progress(txn_id).is_some();
        let in_flight = self.is_group_leader()
            && propose_owed(
                self.sequencer_proposer.as_ref(),
                self.vshard_id,
                txn_id,
                kind,
                bytes.clone(),
            );
        self.owed.insert(
            (txn_id, kind),
            OwedEntry {
                bytes,
                entry_seen,
                in_flight,
            },
        );
    }

    /// Drop every owed entry this node applied, and propose the rest again.
    ///
    /// Runs on the stall tick. An entry proposed since the previous sweep is
    /// skipped once, so an entry on its way through Raft is not proposed a
    /// second time before it can apply.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn retry_owed_sequencer_entries(
        &mut self,
    ) {
        let leads = self.is_group_leader();
        let registry = &self.registry;
        let vshard_id = self.vshard_id;
        self.owed.retain(|(txn_id, kind), owed| {
            let progress = registry.participant_progress(cluster_txn_id(*txn_id), vshard_id);
            owed.entry_seen |= progress.is_some();
            !kind.is_applied(progress, owed.entry_seen)
        });

        if !leads {
            // Every entry stays owed: this replica proposes it if it comes
            // to lead.
            return;
        }
        for ((txn_id, kind), owed) in self.owed.iter_mut() {
            if owed.in_flight {
                owed.in_flight = false;
                continue;
            }
            self.metrics
                .record_sequencer_propose_retry(kind.metric_index());
            owed.in_flight = propose_owed(
                self.sequencer_proposer.as_ref(),
                vshard_id,
                *txn_id,
                *kind,
                owed.bytes.clone(),
            );
        }
    }

    /// The registry's view of `txn_id` for this scheduler's vShard.
    fn participant_progress(&self, txn_id: TxnId) -> Option<ParticipantProgress> {
        self.registry
            .participant_progress(cluster_txn_id(txn_id), self.vshard_id)
    }
}

/// The completion registry's key for `txn_id`.
fn cluster_txn_id(txn_id: TxnId) -> nodedb_cluster::calvin::TxnId {
    nodedb_cluster::calvin::TxnId::new(txn_id.epoch, txn_id.position)
}

/// Propose `bytes`. Returns `true` when the entry left this node.
fn propose_owed(
    proposer: &dyn SequencerProposer,
    vshard_id: u32,
    txn_id: TxnId,
    kind: OwedKind,
    bytes: Vec<u8>,
) -> bool {
    match proposer.propose(bytes) {
        Ok(_) => true,
        Err(e) => {
            debug!(
                vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                kind = kind.label(),
                error = %e,
                "calvin: sequencer entry not proposed; the stall tick proposes it again",
            );
            false
        }
    }
}

#[cfg(test)]
#[path = "retry_tests.rs"]
mod tests;
