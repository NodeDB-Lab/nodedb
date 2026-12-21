// SPDX-License-Identifier: BUSL-1.1

//! Moded lock acquisition and FIFO waiter queueing.

use std::collections::{BTreeMap, BTreeSet};

use crate::control::cluster::calvin::scheduler::lock::lock_entry::{
    AcquireOutcome, Acquisition, LockMode,
};
use crate::control::cluster::calvin::scheduler::lock::lock_key::{LockKey, TxnId};

use super::classify::KeyState;
use super::types::{ConflictResolution, LockManager};

impl LockManager {
    /// Acquire every key of `keys` for `txn`, each in its own mode.
    ///
    /// The request merges with any request `txn` already waits on. A key the
    /// txn names twice takes the merged mode (see [`LockMode::merge`]).
    ///
    /// When no key conflicts, `txn` takes every key and the call returns
    /// [`AcquireOutcome::Ready`]. A key conflicts when an incompatible holder
    /// holds it, or when an earlier waiter queues on it.
    ///
    /// A conflicting request is resolved under WOUND-WAIT (see
    /// [`Self::resolve_conflict`]). `TxnId` order is the replicated total
    /// order, so the decision is identical on every replica:
    /// - Every conflicting holder is a younger read reservation in `Shared`
    ///   mode, and nobody waits on a conflicting key: `txn` revokes those
    ///   reservations and takes every key.
    /// - Otherwise `txn` takes every key it can take now and waits FIFO on the
    ///   rest. Calls arrive in sequencer order, so every key grants its
    ///   requesters in sequencer order, whatever order earlier holders
    ///   release in.
    ///
    /// A held key the request raises past its other holders drops the hold
    /// (see [`Self::enqueue`]). Waiters that this completes return in
    /// [`Acquisition::promoted`]. The caller dispatches them.
    pub fn acquire(&mut self, txn: TxnId, keys: BTreeMap<LockKey, LockMode>) -> Acquisition {
        let mut request = self.pending_keys.remove(&txn).unwrap_or_default();
        for (key, mode) in keys {
            request
                .entry(key)
                .and_modify(|held| *held = held.merge(mode))
                .or_insert(mode);
        }
        let states: Vec<KeyState> = request
            .iter()
            .map(|(key, mode)| self.classify(txn, key, *mode))
            .collect();

        let resolution = if states.contains(&KeyState::Conflict) {
            Some(self.resolve_conflict(txn, &request, &states))
        } else {
            None
        };

        let mut promoted: BTreeSet<TxnId> = BTreeSet::new();
        let outcome = match resolution {
            None => {
                for (key, mode) in &request {
                    self.grant(txn, key, *mode);
                }
                self.finish_ready(txn, request);
                AcquireOutcome::Ready
            }
            Some(ConflictResolution::Wound) => {
                for ((key, mode), state) in request.iter().zip(&states) {
                    match state {
                        KeyState::Conflict => self.wound(txn, key, *mode),
                        KeyState::Free | KeyState::Held | KeyState::Join => {
                            self.grant(txn, key, *mode)
                        }
                    }
                }
                self.finish_ready(txn, request);
                AcquireOutcome::Ready
            }
            Some(ConflictResolution::Block) => {
                for ((key, mode), state) in request.iter().zip(&states) {
                    match state {
                        KeyState::Conflict => self.enqueue(txn, key, *mode, &mut promoted),
                        KeyState::Free | KeyState::Held | KeyState::Join => {
                            self.grant(txn, key, *mode)
                        }
                    }
                }
                self.pending_keys.insert(txn, request);
                AcquireOutcome::Blocked
            }
        };
        Acquisition {
            outcome,
            promoted: promoted.into_iter().collect(),
        }
    }

    /// Record `txn` as holder of every key of `request`.
    pub(super) fn finish_ready(&mut self, txn: TxnId, request: BTreeMap<LockKey, LockMode>) {
        self.held_locks
            .entry(txn)
            .or_default()
            .extend(request.into_keys());
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "acquire_tests.rs"]
mod tests;
