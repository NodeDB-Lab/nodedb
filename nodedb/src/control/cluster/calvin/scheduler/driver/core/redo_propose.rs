// SPDX-License-Identifier: BUSL-1.1

//! The data-group leader proposes a committed Calvin slice's stamped redo.
//!
//! The leader proposes right after the resolve, straight to its group with
//! `MultiRaft::propose`: no vShard admission slot and no forward. The
//! leader's write gate exempts a stamped redo, and the scheduler's lock
//! table already orders it against every conflicting write. Entries of
//! non-conflicting txns can enter the log in any order.
//!
//! A redo whose entry passes `tuning.calvin.max_redo_entry_bytes` travels
//! as chunk entries under a stream that names its position and attempt,
//! then a final entry naming the stream. The leader reads it from the core
//! in parts and proposes each chunk as it fills (see `redo_stream`).
//!
//! The txn completes once its redo applies. Until then:
//!
//! | Outcome | Action |
//! |---|---|
//! | `NotLeader` | Demote. The next leader stages the txn again. |
//! | Proposed, then the group applied past the entry with no install | Propose again. |
//! | A transient refusal | Propose again on the stall tick. |
//! | The entry cannot be built | Halt: the verdict is COMMIT, so the txn cannot drop. |
//! | Sequenced after an ordered cut's marker whose barrier this node has not applied | Hold. Propose once the barrier applied. |
//!
//! Every copy that commits installs at most once: the apply loop claims the
//! position in the vShard's applied ledger.

use std::sync::atomic::Ordering;

use nodedb_cluster::ClusterError;
use nodedb_raft::RaftError;

use super::super::types::CommitState;
use super::halt::{HaltReason, HaltStep};
use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::wal_replication::ReplicatedWrite;
use crate::control::wal_replication::encode::{
    CalvinEntryStamps, RedoEntryTarget, RedoProposal, calvin_redo_proposal,
};
use crate::wal::RedoStreamId;

use super::redo_stream::{OwedBody, StreamStep};

/// A committed slice's redo, kept while it is proposed.
#[derive(Debug, Clone)]
pub(in crate::control::cluster::calvin::scheduler::driver) struct OwedRedo {
    /// The whole redo for an inline body, the header fields alone for a
    /// streamed one.
    pub payload: crate::control::wal_replication::transaction_redo::TransactionRedoPayload,
    pub stamps: CalvinEntryStamps,
    pub target: RedoEntryTarget,
    /// Proposals made so far. Each names its own chunk stream.
    pub attempts: u32,
    pub body: OwedBody,
}

/// Why a proposal did not reach the log.
pub(in crate::control::cluster::calvin::scheduler::driver::core) enum ProposeRefusal {
    /// This node does not lead the vShard's data group.
    NotLeader,
    /// The group cannot take it now. The stall tick proposes again.
    Transient(String),
    /// The entries cannot be built.
    Unbuildable(String),
}

impl Scheduler {
    /// Propose the redo `txn_id` owes, and record where it landed.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn propose_calvin_redo(
        &mut self,
        txn_id: TxnId,
    ) {
        if self
            .pending
            .get(&txn_id)
            .and_then(|pending| pending.redo.as_ref())
            .is_none()
        {
            return;
        }
        #[cfg(feature = "failpoints")]
        if self.redo_propose_held(txn_id) {
            return;
        }
        // A txn sequenced after an ordered cut's marker proposes its redo
        // only once this node applied the cut's barrier in the vShard's
        // group, so the redo lands after the barrier. The pass that ends the
        // hold proposes it again.
        if self.held_for_cut(txn_id.epoch) {
            return;
        }
        // A snapshot install replaced this vShard's base since this
        // scheduler started. The next scheduler starts from the installed
        // state and stages the txn again.
        if self.install_gate.is_retired(&self.shared, self.vshard_id) {
            return;
        }
        // A halt released the txn's gates: take them back, or refuse a redo
        // into a recreated collection.
        if let Err(error) = self.regate(txn_id) {
            self.halt_apply(
                txn_id,
                HaltReason::RedoProposeFailed,
                HaltStep::RedoPropose,
                error.to_string(),
            );
            return;
        }
        let streamed = self
            .pending
            .get(&txn_id)
            .and_then(|pending| pending.redo.as_ref())
            .and_then(|owed| match &owed.body {
                OwedBody::Inline => None,
                OwedBody::Streamed(progress) => Some(progress.is_some()),
            });
        let proposed = match streamed {
            // A streamed redo with no attempt open starts one from part 0.
            Some(false) => {
                self.start_resolve(txn_id);
                return;
            }
            Some(true) => match self.advance_stream(txn_id) {
                Ok(StreamStep::Final(at)) => Ok(at),
                Ok(StreamStep::NeedPart) => {
                    self.start_resolve(txn_id);
                    return;
                }
                Ok(StreamStep::Held) => {
                    tracing::debug!(
                        node_id = self.shared.node_id,
                        vshard_id = self.vshard_id,
                        epoch = txn_id.epoch,
                        position = txn_id.position,
                        "calvin: redo stream held at a fail point before its second chunk"
                    );
                    return;
                }
                Err(refusal) => Err(refusal),
            },
            None => self
                .attempt_entries(txn_id)
                .and_then(|entries| self.propose_entries(entries)),
        };
        match proposed {
            Ok(proposed) => {
                self.shared
                    .calvin
                    .counters
                    .redo_proposals
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(pending) = self.pending.get_mut(&txn_id) {
                    pending.commit_state = CommitState::AwaitingRedoApply {
                        proposed: Some(proposed),
                    };
                }
            }
            Err(ProposeRefusal::NotLeader) => self.on_not_leader(),
            Err(ProposeRefusal::Transient(error)) => {
                tracing::debug!(
                    vshard_id = self.vshard_id,
                    epoch = txn_id.epoch,
                    position = txn_id.position,
                    %error,
                    "calvin: redo not proposed; the stall tick proposes it again"
                );
                if let Some(pending) = self.pending.get_mut(&txn_id) {
                    pending.commit_state = CommitState::AwaitingRedoApply { proposed: None };
                }
            }
            Err(ProposeRefusal::Unbuildable(error)) => self.halt_apply(
                txn_id,
                HaltReason::RedoProposeFailed,
                HaltStep::RedoPropose,
                format!("the committed slice's redo entry cannot be built: {error}"),
            ),
        }
    }

    /// Whether a crash test holds `txn_id`'s redo: it resolved and no copy
    /// entered the log. The stall tick asks again.
    #[cfg(feature = "failpoints")]
    fn redo_propose_held(&self, txn_id: TxnId) -> bool {
        let held = self
            .pending
            .get(&txn_id)
            .and_then(|pending| pending.redo.as_ref())
            .is_some_and(|owed| {
                crate::control::fail_gate::holds_redo_propose(
                    self.shared.node_id,
                    &owed.payload.collections,
                )
            });
        if held {
            tracing::info!(
                node_id = self.shared.node_id,
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                "calvin: redo proposal held at a fail point"
            );
        }
        held
    }

    /// The encoded entries of the next proposal attempt of `txn_id`.
    fn attempt_entries(&mut self, txn_id: TxnId) -> Result<Vec<Vec<u8>>, ProposeRefusal> {
        let max_entry_bytes = self.shared.redo_chunks.limits().max_entry_bytes;
        let vshard = self.vshard_id;
        let until = self.request_deadline();
        let Some(owed) = self
            .pending
            .get_mut(&txn_id)
            .and_then(|pending| pending.redo.as_mut())
        else {
            return Err(ProposeRefusal::Unbuildable(
                "the txn owes no redo".to_owned(),
            ));
        };
        let stream = RedoStreamId::Calvin {
            vshard,
            epoch: txn_id.epoch,
            position: txn_id.position,
            attempt: owed.attempts,
        };
        owed.attempts = owed.attempts.saturating_add(1);
        let unbuildable = |error: crate::Error| ProposeRefusal::Unbuildable(error.to_string());
        let proposal = calvin_redo_proposal(
            owed.target,
            &owed.payload,
            &owed.stamps,
            stream,
            max_entry_bytes,
        )
        .map_err(unbuildable)?;
        let (chunks, last) = match proposal {
            RedoProposal::Inline(last) => (Vec::new(), last),
            RedoProposal::Chunked {
                stream,
                chunks,
                last,
            } => {
                let len = if let Some(ReplicatedWrite::RedoChunk { len, .. }) =
                    chunks.first().map(|chunk| &chunk.write)
                {
                    *len
                } else {
                    0
                };
                // The leader bounds the node's open stream bytes: a stream
                // past the cap waits for the stall tick.
                self.shared
                    .redo_chunks
                    .admit_stream(stream, len, until)
                    .map_err(|refusal| ProposeRefusal::Transient(refusal.to_string()))?;
                (chunks, last)
            }
        };
        let mut entries = Vec::with_capacity(chunks.len() + 1);
        for entry in chunks.iter().chain(std::iter::once(&last)) {
            entries.push(entry.encode().map_err(unbuildable)?);
        }
        Ok(entries)
    }

    /// Append `entries` to this vShard's data-group log, in order. Returns
    /// `(group_id, log_index)` of the last.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn propose_entries(
        &self,
        entries: Vec<Vec<u8>>,
    ) -> Result<(u64, u64), ProposeRefusal> {
        let mut mr = self.multi_raft.lock().unwrap_or_else(|p| p.into_inner());
        let mut last = None;
        for bytes in entries {
            match mr.propose(self.vshard_id, bytes) {
                Ok(at) => last = Some(at),
                Err(ClusterError::Raft(RaftError::NotLeader { .. })) => {
                    return Err(ProposeRefusal::NotLeader);
                }
                Err(error) => return Err(ProposeRefusal::Transient(error.to_string())),
            }
        }
        last.ok_or_else(|| ProposeRefusal::Unbuildable("a redo with no entry".to_owned()))
    }

    /// Propose again every owed redo that is not in the log: never
    /// proposed, refused, or proposed and passed by the group's applied
    /// index with no install, which a new term's entries overwrote. Runs
    /// on the stall tick, after the inbox drained, on the leader only.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn retry_redo_proposals(
        &mut self,
    ) {
        if !self.role.is_leader() {
            return;
        }
        let owed: Vec<(TxnId, Option<(u64, u64)>)> = self
            .pending
            .iter()
            .filter_map(|(txn_id, pending)| match pending.commit_state {
                CommitState::AwaitingRedoApply { proposed } => Some((*txn_id, proposed)),
                CommitState::Following
                | CommitState::StagingParts { .. }
                | CommitState::Staged
                | CommitState::AwaitingVerdict
                | CommitState::AwaitingResolveTurn
                | CommitState::AwaitingRedoResolve
                | CommitState::AwaitingDrop
                | CommitState::AwaitingRestage
                | CommitState::ReadingPassive => None,
            })
            .collect();
        for (txn_id, proposed) in owed {
            let lost = match proposed {
                None => true,
                Some((group_id, log_index)) => {
                    self.shared.applied_index_watcher(group_id).current() >= log_index
                }
            };
            if lost {
                if proposed.is_some() {
                    tracing::warn!(
                        vshard_id = self.vshard_id,
                        epoch = txn_id.epoch,
                        position = txn_id.position,
                        "calvin: the group applied past the slice's redo with no install; \
                         proposing it again"
                    );
                }
                self.propose_calvin_redo(txn_id);
            }
            if !self.role.is_leader() {
                return;
            }
        }
    }
}

#[cfg(test)]
#[path = "redo_propose_tests.rs"]
mod tests;
