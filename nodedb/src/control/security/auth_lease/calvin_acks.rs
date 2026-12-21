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

/// Acks taken from the sequencer log and not yet settled.
#[derive(Debug, Default)]
pub struct CalvinAckCoverage {
    pending: Mutex<VecDeque<AppliedCompletionAck>>,
}

impl CalvinAckCoverage {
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
        while let Some(ack) = pending.front() {
            let settled = !replicates(ack.vshard_id)
                || ledgers
                    .get(ack.vshard_id)
                    .is_some_and(|ledger| ledger.is_applied(ack.txn.epoch, ack.txn.position));
            if !settled {
                break;
            }
            pending.pop_front();
        }
        match pending.front() {
            Some(ack) => applied.min(ack.index.saturating_sub(1)),
            None => applied,
        }
    }
}

#[cfg(test)]
#[path = "calvin_acks_tests.rs"]
mod tests;
