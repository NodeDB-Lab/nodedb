// SPDX-License-Identifier: BUSL-1.1

//! The resolve turn of a slice that reads a whole collection at resolve.
//!
//! A committed slice resolves as soon as its verdict arrives, and its redo
//! is proposed at once: the log orders it against every other entry of the
//! group, and conflicting txns never overlap under the lock table. A
//! TRUNCATE of rows is the exception. Its resolve reads every row of the
//! collection, so it waits until every lower txn of this vShard finished:
//! their rows are then installed, and no higher txn's rows are.
//!
//! Every wait points at a lower transaction: the scheduler takes input, and
//! grants locks, in sequencer order. So the turn order adds no wait cycle.

use super::super::types::CommitState;
use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Resolve the lowest unfinished transaction when it waits for its turn.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn pump_resolve_turn(
        &mut self,
    ) {
        let Some(lowest) = self.lowest_unfinished() else {
            return;
        };
        let at_turn = self
            .pending
            .get(&lowest)
            .is_some_and(|pending| pending.commit_state == CommitState::AwaitingResolveTurn);
        if at_turn {
            self.start_resolve(lowest);
        }
    }

    /// The lowest transaction of this vShard that has not finished: in
    /// flight, blocked on a lock, or waiting at a dependent-read barrier.
    fn lowest_unfinished(&self) -> Option<TxnId> {
        let pending = self.pending.keys().next().copied();
        let barrier = self.dependent_barrier.keys().next().copied();
        let blocked = self
            .blocked
            .values()
            .map(|blocked| TxnId::new(blocked.txn.epoch, blocked.txn.position))
            .min();
        // A multi-part txn holding its locks while its parts arrive is
        // unfinished too: every later whole-collection resolve waits for it.
        let awaiting_parts = self.parts.lowest_awaiting();
        [pending, barrier, blocked, awaiting_parts]
            .into_iter()
            .flatten()
            .min()
    }
}

#[cfg(test)]
#[path = "resolve_turn_tests.rs"]
mod tests;
