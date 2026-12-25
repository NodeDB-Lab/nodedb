// SPDX-License-Identifier: BUSL-1.1

//! Coverage of the sequencer group.
//!
//! A Calvin transaction is acknowledged once every participant vShard's
//! leader proposed a `CompletionAck` to the sequencer log. Every other
//! replica of the vShard applies the transaction in its own time. This node
//! covers sequencer index `i` when it applied the sequencer log through `i`
//! and, for every ack at or below `i` naming a vShard this node replicates,
//! its own scheduler applied that transaction too.
//!
//! The sequencer state machine records each ack it applies. This tracker
//! takes them in log order and settles each against the vShard's applied
//! ledger on this node. The first unsettled ack bounds the coverage.

use std::collections::VecDeque;
use std::sync::Mutex;

use nodedb_cluster::calvin::{AppliedCompletionAck, CalvinCompletionRegistry};

use crate::control::cluster::calvin::scheduler::CalvinAppliedLedgers;

/// The earliest completion ack currently blocking sequencer coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsettledAck {
    pub index: u64,
    pub vshard_id: u32,
    pub epoch: u64,
    pub position: u32,
    /// Whether this node holds a [`crate::control::cluster::calvin::scheduler::CalvinAppliedLedger`]
    /// for `vshard_id`.
    pub has_ledger: bool,
}

impl std::fmt::Display for UnsettledAck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "index {} vshard {} txn ({}, {}) ledger={}",
            self.index, self.vshard_id, self.epoch, self.position, self.has_ledger
        )
    }
}

/// Acks taken from the sequencer log and not yet settled.
#[derive(Debug, Default)]
pub struct CalvinAckCoverage {
    pending: Mutex<VecDeque<AppliedCompletionAck>>,
    unsettled_head: Mutex<Option<UnsettledAck>>,
}

impl CalvinAckCoverage {
    /// The earliest unsettled ack recorded by the most recent
    /// [`Self::covered_through`] call, or `None` when all acks settled.
    pub fn unsettled_head(&self) -> Option<UnsettledAck> {
        *self
            .unsettled_head
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// The sequencer index this node covers, given that it applied the
    /// sequencer log through `applied`, read before this call.
    ///
    /// `replicates` answers whether this node replicates a vShard. An ack for
    /// a vShard it does not replicate settles at once: this node never plans
    /// against that vShard's rows.
    pub fn covered_through(
        &self,
        registry: &CalvinCompletionRegistry,
        ledgers: &CalvinAppliedLedgers,
        applied: u64,
        replicates: impl Fn(u32) -> bool,
    ) -> u64 {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        pending.extend(registry.applied_acks.drain());
        let mut head = None;
        while let Some(ack) = pending.front() {
            if !replicates(ack.vshard_id) {
                pending.pop_front();
                continue;
            }
            let ledger = ledgers.get(ack.vshard_id);
            let settled = ledger
                .as_ref()
                .is_some_and(|l| l.is_applied(ack.txn.epoch, ack.txn.position));
            if !settled {
                head = Some(UnsettledAck {
                    index: ack.index,
                    vshard_id: ack.vshard_id,
                    epoch: ack.txn.epoch,
                    position: ack.txn.position,
                    has_ledger: ledger.is_some(),
                });
                break;
            }
            pending.pop_front();
        }
        *self
            .unsettled_head
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = head;
        match head {
            Some(ack) => applied.min(ack.index.saturating_sub(1)),
            None => applied,
        }
    }
}

#[cfg(test)]
#[path = "calvin_acks_tests.rs"]
mod tests;
