// SPDX-License-Identifier: BUSL-1.1

//! Shared-lock reservations and the wound-wait conflict resolution used by
//! acquisition.

use std::collections::BTreeMap;

use smallvec::SmallVec;

use crate::control::cluster::calvin::scheduler::lock::lock_entry::{Acquisition, LockMode};
use crate::control::cluster::calvin::scheduler::lock::lock_key::{LockKey, TxnId};

use super::classify::KeyState;
use super::types::{ConflictResolution, LockManager};

impl LockManager {
    /// Decide how `txn` resolves a request with at least one conflicting key.
    ///
    /// Pure read over the lock table. `txn` wounds only when every conflicting
    /// key meets all of these:
    /// - nobody waits on the key, so no earlier request is passed;
    /// - every other holder holds the key `Shared`;
    /// - every other holder is a read reservation (`TxnId::is_reservation`)
    ///   younger than `txn`.
    ///
    /// A transaction holder is executing work and is never wounded, whatever
    /// its mode. Otherwise `txn` blocks.
    pub(super) fn resolve_conflict(
        &self,
        txn: TxnId,
        request: &BTreeMap<LockKey, LockMode>,
        states: &[KeyState],
    ) -> ConflictResolution {
        for (key, state) in request.keys().zip(states) {
            if *state != KeyState::Conflict {
                continue;
            }
            let Some(entry) = self.table.get(key) else {
                return ConflictResolution::Block;
            };
            if !entry.waiters.is_empty() {
                return ConflictResolution::Block;
            }
            let mut others = entry.holders.iter().filter(|(h, _)| *h != txn).peekable();
            if others.peek().is_none() {
                return ConflictResolution::Block;
            }
            if others.any(|(holder, held)| {
                *held != LockMode::Shared || !holder.is_reservation() || txn >= *holder
            }) {
                return ConflictResolution::Block;
            }
        }
        ConflictResolution::Wound
    }

    /// Revoke every other holder of `key` and make `txn` its sole holder in
    /// `mode`, merged with any mode `txn` already held it in.
    ///
    /// A revoked holder that is blocked and whose request names `key` waits
    /// on it again, in its held mode merged with the requested one. A blocked
    /// txn thus holds or waits on every key of its request. Any other revoked
    /// reservation degrades to plain OCC, with no notification.
    pub(super) fn wound(&mut self, txn: TxnId, key: &LockKey, mode: LockMode) {
        let Some(entry) = self.table.get_mut(key) else {
            return;
        };
        let wanted = entry.mode_of(txn).map_or(mode, |own| own.merge(mode));
        let revoked: SmallVec<[(TxnId, LockMode); 2]> = entry
            .holders
            .drain(..)
            .filter(|(holder, _)| *holder != txn)
            .collect();
        entry.holders.push((txn, wanted));
        entry.mode = wanted;
        // The conflict resolution admits a wound only on a key nobody waits
        // on, so these waiters lead the queue, in grant order.
        for (holder, held) in revoked {
            let Some(requested) = self
                .pending_keys
                .get(&holder)
                .and_then(|request| request.get(key))
            else {
                continue;
            };
            entry.waiters.push_back((holder, held.merge(*requested)));
            self.waiting.entry(holder).or_default().insert(key.clone());
        }
        self.wake_watchers(key);
    }

    /// Acquire a **shared** lock on a single `key` for `txn`: a read
    /// reservation. Same rules as [`Self::acquire`]. A reservation that
    /// meets an incompatible holder or an earlier waiter waits FIFO.
    pub fn acquire_shared(&mut self, txn: TxnId, key: LockKey) -> Acquisition {
        self.acquire(txn, BTreeMap::from([(key, LockMode::Shared)]))
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "wound_wait_tests.rs"]
mod tests;
