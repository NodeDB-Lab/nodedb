// SPDX-License-Identifier: BUSL-1.1

//! Lock release and FIFO, mode-aware waiter promotion.

use std::collections::BTreeSet;

use crate::control::cluster::calvin::scheduler::lock::lock_entry::LockMode;
use crate::control::cluster::calvin::scheduler::lock::lock_key::{LockKey, TxnId};

use super::types::LockManager;

impl LockManager {
    /// Release every lock `txn` holds and every wait it queues.
    ///
    /// `txn` leaves the holders and the waiters of every key it held or
    /// requested. Each such key then promotes its waiters (see
    /// [`Self::promote_waiters`]). A waiter that now holds ALL its requested
    /// keys moves from `pending_keys` to `held_locks`.
    ///
    /// Returns the fully-promoted `TxnId`s in ascending order. The caller
    /// dispatches them.
    pub fn release(&mut self, txn: TxnId) -> Vec<TxnId> {
        let mut keys: BTreeSet<LockKey> = self.held_locks.remove(&txn).unwrap_or_default();
        if let Some(pending) = self.pending_keys.remove(&txn) {
            keys.extend(pending.into_keys());
        }
        let waited = self.waiting.remove(&txn).unwrap_or_default();

        let mut newly_promoted: BTreeSet<TxnId> = BTreeSet::new();
        for key in &keys {
            if let Some(entry) = self.table.get_mut(key) {
                entry.drop_holder(txn);
                // A holder never waits on its own key, so only waited keys
                // scan the queue.
                if waited.contains(key) {
                    entry.waiters.retain(|(w, _)| *w != txn);
                }
                self.promote_waiters(key, &mut newly_promoted);
            }
            self.wake_watchers(key);
        }
        newly_promoted.into_iter().collect()
    }

    /// Wake and drop every write-admission watcher filed under `key`.
    /// `notify_one` stores a permit, so a watcher not yet asleep still wakes.
    pub(super) fn wake_watchers(&mut self, key: &LockKey) {
        if let Some(signals) = self.watchers.remove(key) {
            for signal in signals {
                signal.notify_one();
            }
        }
    }

    /// Grant the front of `key`'s waiter queue while it is compatible with the
    /// current holders, in FIFO order.
    ///
    /// A key with no holders grants its first waiter in that waiter's mode,
    /// then every following waiter compatible with it. A key with neither
    /// holders nor waiters is removed. Each grant drops `key` from the
    /// waiter's `waiting` set. A waiter whose set empties holds its whole
    /// request: it moves into `held_locks` and joins `newly_promoted`.
    pub(super) fn promote_waiters(&mut self, key: &LockKey, newly_promoted: &mut BTreeSet<TxnId>) {
        let mut granted: Vec<TxnId> = Vec::new();
        let mut evicted_reservations: Vec<TxnId> = Vec::new();
        let Some(entry) = self.table.get_mut(key) else {
            return;
        };
        while let Some(&(next, mode)) = entry.waiters.front() {
            if !entry.holders.is_empty() && !entry.mode.compatible(mode) {
                // Never let uncommitted `Shared` reservations stall a committed
                // transaction at the front of the FIFO queue (#781).
                if !next.is_reservation()
                    && entry
                        .holders
                        .iter()
                        .all(|(h, held)| h.is_reservation() && *held == LockMode::Shared)
                {
                    evicted_reservations.extend(entry.holders.drain(..).map(|(h, _)| h));
                    entry.mode = LockMode::Shared;
                } else {
                    break;
                }
            }
            entry.waiters.pop_front();
            entry.hold(next, mode);
            granted.push(next);
        }
        if entry.holders.is_empty() && entry.waiters.is_empty() {
            self.table.remove(key);
        }

        for holder in evicted_reservations {
            if let Some(held) = self.held_locks.get_mut(&holder) {
                held.remove(key);
                if held.is_empty() {
                    self.held_locks.remove(&holder);
                }
            }
            if let Some(requested) = self
                .pending_keys
                .get(&holder)
                .and_then(|request| request.get(key))
                && let Some(entry) = self.table.get_mut(key)
            {
                entry
                    .waiters
                    .push_back((holder, LockMode::Shared.merge(*requested)));
                self.waiting.entry(holder).or_default().insert(key.clone());
            }
        }

        for next in granted {
            #[cfg(test)]
            {
                self.promotion_steps += 1;
            }
            let Some(waited) = self.waiting.get_mut(&next) else {
                continue;
            };
            waited.remove(key);
            if !waited.is_empty() {
                continue;
            }
            self.waiting.remove(&next);
            if let Some(request) = self.pending_keys.remove(&next) {
                self.finish_ready(next, request);
                newly_promoted.insert(next);
            }
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "release_tests.rs"]
mod tests;
