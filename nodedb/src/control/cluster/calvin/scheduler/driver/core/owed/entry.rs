// SPDX-License-Identifier: BUSL-1.1

//! Owed sequencer entries: what the scheduler proposes, and how it tells
//! that an entry is applied.
//!
//! A proposal can be lost: a node that does not lead the sequencer group
//! refuses it, and a leader change can drop an appended entry. A lost vote
//! leaves every participant waiting for a verdict forever. So the scheduler
//! keeps each proposal in [`OwedEntries`] and proposes it again on the stall
//! tick until this node's completion registry shows its effect.

use std::collections::BTreeMap;

use nodedb_cluster::calvin::{AbortCause, ParticipantProgress, SequencerEntry};

use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::cluster::calvin::scheduler::metrics::sequencer_propose_kind;

/// A sequencer entry the scheduler proposes for one txn on its vShard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerProposal {
    /// This vShard's commit vote. `Some(cause)` is an abort vote.
    Vote { abort: Option<AbortCause> },
    /// This vShard applied or dropped the txn. `result` is the apply result
    /// the coordinator reads: the timeseries install counts of the apply.
    /// Empty when there are none.
    CompletionAck { result: Vec<u8> },
}

impl SchedulerProposal {
    /// The owed-entry kind this proposal fills.
    pub fn kind(&self) -> OwedKind {
        match self {
            Self::Vote { .. } => OwedKind::Vote,
            Self::CompletionAck { .. } => OwedKind::CompletionAck,
        }
    }

    /// The sequencer entry for `txn_id` proposed by `vshard`'s scheduler on
    /// node `node_id`.
    pub fn entry(&self, txn_id: TxnId, vshard: u32, node_id: u64) -> SequencerEntry {
        let (epoch, position) = (txn_id.epoch, txn_id.position);
        match self {
            Self::Vote { abort: None } => SequencerEntry::Vote {
                epoch,
                position,
                vshard,
            },
            Self::Vote { abort: Some(cause) } => SequencerEntry::AbortVote {
                epoch,
                position,
                vshard,
                reason: cause.reason,
                refusal: cause.refusal.clone(),
            },
            Self::CompletionAck { result } => SequencerEntry::CompletionAck {
                epoch,
                position,
                vshard_id: vshard,
                result: result.clone(),
                from_node: node_id,
            },
        }
    }
}

/// The kind of an owed entry. A txn owes at most one entry of each kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum OwedKind {
    Vote,
    CompletionAck,
}

impl OwedKind {
    /// Short name for logs.
    pub fn label(self) -> &'static str {
        sequencer_propose_kind::LABELS[self.metric_index()]
    }

    /// Index into the `sequencer_propose_kind` metric labels.
    pub fn metric_index(self) -> usize {
        match self {
            Self::Vote => sequencer_propose_kind::VOTE,
            Self::CompletionAck => sequencer_propose_kind::COMPLETION_ACK,
        }
    }

    /// Whether this node applied the entry of this kind.
    ///
    /// `progress` is the registry's view of the txn for the scheduler's
    /// vShard. `entry_seen` is whether the registry held an entry for the
    /// txn at an earlier check. The registry evicts only a terminal entry:
    /// its verdict is stored and every participant acked, so the txn needs
    /// no entry of any kind. A missing entry that was never seen means this
    /// node has not seeded the txn, so the entry is still owed.
    ///
    /// A stored verdict also settles a vote: the verdict forms only once
    /// every participant's vote is in the tally.
    pub fn is_applied(self, progress: Option<ParticipantProgress>, entry_seen: bool) -> bool {
        let Some(p) = progress else {
            return entry_seen;
        };
        match self {
            Self::Vote => p.voted || p.has_verdict,
            Self::CompletionAck => p.acked,
        }
    }
}

/// One owed sequencer entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwedEntry {
    /// The msgpack-encoded `SequencerEntry`.
    pub bytes: Vec<u8>,
    /// The registry held an entry for the txn at some check.
    pub entry_seen: bool,
    /// The last proposal left this node after the previous sweep. The next
    /// sweep skips the entry once, which gives it one tick to apply.
    pub in_flight: bool,
}

/// Owed entries keyed by txn and kind, in deterministic order.
///
/// Bounded: it holds at most one entry per (txn, kind), and a txn owes at
/// most two kinds, a vote and a completion ack. An entry leaves once this
/// node applies it. Entries pile up only
/// while no sequencer leader is reachable, and then the sequencer admits no
/// new txns either.
pub type OwedEntries = BTreeMap<(TxnId, OwedKind), OwedEntry>;

#[cfg(test)]
#[path = "entry_tests.rs"]
mod tests;
