// SPDX-License-Identifier: BUSL-1.1

//! Deterministic lease-based reaping of orphaned Calvin read reservations.
//!
//! A read reservation installs a SHARED lock owned by a reservation-band
//! [`TxnId`] (see [`TxnId::is_reservation`]). If the coordinator that owns it
//! crashes during think-time before committing or aborting, the shared lock
//! leaks and can block younger writers forever. [`LockManager::reap_expired_shared`]
//! releases any such reservation whose owner epoch has fallen behind a
//! replicated logical threshold — no wall clock, so every replica reaps
//! identically given the same input order.

use std::collections::BTreeSet;

use super::lock_entry::LockMode;
use super::lock_key::TxnId;
use super::manager::LockManager;

impl LockManager {
    /// Reap every SHARED reservation whose owner mint-epoch is older than
    /// `epoch_threshold`, releasing it through the normal `release` path (so any
    /// waiter queued behind the freed key is promoted exactly like a live
    /// release). Returns the promoted waiter ids, ready for `dispatch_promoted`.
    ///
    /// Restricted to owners in the reservation band (`is_reservation()`) — a real
    /// transaction's lock owner is never in this band, so a real txn's locks can
    /// never be reaped. A reservation that still waits for a key is reaped too,
    /// so it never blocks the waiters queued behind it. An owner that holds or
    /// requests any key in a mode other than `Shared` (a commit in flight under
    /// that reservation) is left alone.
    pub fn reap_expired_shared(&mut self, epoch_threshold: u64) -> Vec<TxnId> {
        let owners: BTreeSet<TxnId> = self
            .held_locks
            .keys()
            .chain(self.pending_keys.keys())
            .copied()
            .filter(|owner| owner.is_reservation() && owner.epoch < epoch_threshold)
            .collect();
        let expired: Vec<TxnId> = owners
            .into_iter()
            .filter(|owner| self.holds_only_shared(*owner))
            .collect();

        let mut promoted = Vec::new();
        for owner in expired {
            tracing::debug!(
                epoch = owner.epoch,
                position = owner.position,
                "calvin: reaping lease-expired shared reservation"
            );
            promoted.extend(self.release(owner));
        }
        promoted.sort();
        promoted.dedup();
        promoted
    }

    /// Whether every key `owner` holds, and every key it waits for, is
    /// `Shared`. A key whose entry a wound revoked from `owner` does not count.
    fn holds_only_shared(&self, owner: TxnId) -> bool {
        let held_shared = self.held_locks.get(&owner).is_none_or(|keys| {
            keys.iter().all(|key| {
                self.table
                    .get(key)
                    .and_then(|e| e.mode_of(owner))
                    .is_none_or(|mode| mode == LockMode::Shared)
            })
        });
        let waits_shared = self
            .pending_keys
            .get(&owner)
            .is_none_or(|keys| keys.values().all(|mode| *mode == LockMode::Shared));
        held_shared && waits_shared
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "reap_tests.rs"]
mod tests;
