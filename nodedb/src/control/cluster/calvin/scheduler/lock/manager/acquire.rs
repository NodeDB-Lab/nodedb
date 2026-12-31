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
                        KeyState::Conflict => {
                            // Even when another key blocks this committed txn,
                            // still wound any uncommitted `Shared` reservation
                            // on this key so releasing the blocker promotes it
                            // without stalling behind the reservation (#781).
                            if !txn.is_reservation() && self.can_wound_key(txn, key) {
                                self.wound(txn, key, *mode);
                            } else {
                                self.enqueue(txn, key, *mode, &mut promoted);
                            }
                        }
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

    /// Hand off any uncommitted `Shared` reservation held by `reservation` to
    /// committed `txn_id` (`!txn_id.is_reservation()`), then acquire `keys`
    /// under `txn_id` so committed transactions always lock in sequencer
    /// `(epoch, position)` order (#781).
    pub fn promote_reservation_and_acquire(
        &mut self,
        txn_id: TxnId,
        reservation: Option<TxnId>,
        keys: BTreeMap<LockKey, LockMode>,
    ) -> Acquisition {
        let mut promoted: BTreeSet<TxnId> = BTreeSet::new();
        if let Some(res_id) = reservation
            && res_id != txn_id
        {
            let mut res_keys: BTreeSet<LockKey> =
                self.held_locks.remove(&res_id).unwrap_or_default();
            if let Some(pending) = self.pending_keys.remove(&res_id) {
                res_keys.extend(pending.into_keys());
            }
            let waited = self.waiting.remove(&res_id).unwrap_or_default();
            for key in &res_keys {
                if let Some(entry) = self.table.get_mut(key) {
                    let held_mode = entry.mode_of(res_id);
                    entry.drop_holder(res_id);
                    if waited.contains(key) {
                        entry.waiters.retain(|(w, _)| *w != res_id);
                    }
                    if let Some(mode) = held_mode
                        && entry.waiters.is_empty()
                        && keys.contains_key(key)
                    {
                        entry.hold(txn_id, mode);
                        self.held_locks
                            .entry(txn_id)
                            .or_default()
                            .insert(key.clone());
                    } else {
                        self.promote_waiters(key, &mut promoted);
                    }
                }
                self.wake_watchers(key);
            }
        }
        let mut acq = self.acquire(txn_id, keys);
        if !promoted.is_empty() {
            promoted.extend(acq.promoted);
            acq.promoted = promoted.into_iter().collect();
        }
        acq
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
