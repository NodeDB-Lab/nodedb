// SPDX-License-Identifier: BUSL-1.1

//! The lock keys replicated writes hold on their data-group leader.
//!
//! The leader's write gate takes a write's keys before its propose. The keys
//! stay held until the leader's apply loop starts the entry: its enqueue
//! returned, or it concluded without one. The apply loop enqueues a group's
//! writes on their cores in log order, and a core runs its queue in order. A
//! Calvin transaction granted a key after the release therefore stages on
//! the core after the write, and reads the write's effects.
//!
//! The keys also release before the propose tracker answers the entry's
//! proposer. An entry that concludes inside its own apply answers there, before
//! the apply loop sees it start. Its proposer's next write must not find its
//! keys held.
//!
//! The keys are never held across a Data-Plane apply. A write that holds keys
//! waits only for the apply loop to start its entry, which never waits for a
//! lock. So no held key waits for a Calvin transaction to finish.
//!
//! The write's ordinal reservation is held the same way: from the leader's
//! stamp until the apply loop starts the entry. The apply registers its own
//! reservation before it starts, and holds it until the apply completed
//! (`read_cut::reservations`), so a read cut at or above the ordinal closes
//! only once the write applied here.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use crate::control::read_cut::OrdinalReservation;
use crate::types::VShardId;

use super::gate::WriteAdmissionGuard;

/// One ordinal reservation a write through a vShard holds until its apply
/// starts.
type VShardReservation = (VShardId, OrdinalReservation);

/// One write's keys, held for their `Drop`.
struct Held {
    vshard: VShardId,
    _guard: WriteAdmissionGuard,
}

#[derive(Default)]
struct Inner {
    /// Held keys by the `(group_id, log_index)` of the write's entry.
    holds: BTreeMap<(u64, u64), Vec<Held>>,
    /// Per group, the highest log index whose apply started on this node.
    started: HashMap<u64, u64>,
    /// Ordinal reservations by the `(group_id, log_index)` of the write's
    /// entry, with the vShard the write lands on.
    reservations: BTreeMap<(u64, u64), Vec<(VShardId, OrdinalReservation)>>,
}

/// Every replicated write's held keys on this node, by entry.
#[derive(Default)]
pub struct AdmissionHolds {
    inner: Mutex<Inner>,
}

impl AdmissionHolds {
    pub fn new() -> Self {
        Self::default()
    }

    /// Hold `guard` until the apply of entry `log_index` of `group_id`
    /// starts on this node. An entry whose apply started already releases
    /// it at once.
    pub fn hold(
        &self,
        group_id: u64,
        log_index: u64,
        vshard: VShardId,
        guard: WriteAdmissionGuard,
    ) {
        let held = Held {
            vshard,
            _guard: guard,
        };
        // Dropped after the table's mutex: a guard's drop takes the lock
        // table's mutex.
        let _released = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if inner
                .started
                .get(&group_id)
                .is_some_and(|started| *started >= log_index)
            {
                Some(held)
            } else {
                inner
                    .holds
                    .entry((group_id, log_index))
                    .or_default()
                    .push(held);
                None
            }
        };
    }

    /// Hold `reservation` until the apply of entry `log_index` of
    /// `group_id` starts on this node. An entry whose apply started already
    /// releases it at once.
    pub fn hold_reservation(
        &self,
        group_id: u64,
        log_index: u64,
        vshard: VShardId,
        reservation: OrdinalReservation,
    ) {
        // Dropped after the table's mutex: a release takes the reservation
        // registry's mutex.
        let _released = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if inner
                .started
                .get(&group_id)
                .is_some_and(|started| *started >= log_index)
            {
                Some(reservation)
            } else {
                inner
                    .reservations
                    .entry((group_id, log_index))
                    .or_default()
                    .push((vshard, reservation));
                None
            }
        };
    }

    /// The apply of entry `log_index` of `group_id` started on this node,
    /// after every entry of the group below it. Release the keys and the
    /// ordinal reservations every write through it holds.
    pub fn release_through(&self, group_id: u64, log_index: u64) {
        let _released: (Vec<Vec<Held>>, Vec<Vec<VShardReservation>>) = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let started = inner.started.entry(group_id).or_default();
            *started = (*started).max(log_index);
            let range = (group_id, 0)..=(group_id, log_index);
            let through: Vec<(u64, u64)> =
                inner.holds.range(range.clone()).map(|(k, _)| *k).collect();
            let keys = through
                .into_iter()
                .filter_map(|key| inner.holds.remove(&key))
                .collect();
            let through: Vec<(u64, u64)> =
                inner.reservations.range(range).map(|(k, _)| *k).collect();
            let reservations = through
                .into_iter()
                .filter_map(|key| inner.reservations.remove(&key))
                .collect();
            (keys, reservations)
        };
    }

    /// The scheduler of `vshard` stopped on this node, and its lock table
    /// with it. Drop every hold on that table.
    ///
    /// The entries of the dropped holds can still be unstarted. Each one's
    /// admission ticket recorded its landing index, so the vShard's next
    /// scheduler stages nothing before it applied.
    ///
    /// The vShard left this node, so no read here observes it: the ordinal
    /// reservations of its writes release too. A read of the vShard on its
    /// new owners closes its cut there.
    pub fn release_vshard(&self, vshard: VShardId) {
        let _released: (Vec<Held>, Vec<(VShardId, OrdinalReservation)>) = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let mut released = Vec::new();
            inner.holds.retain(|_, held| {
                let (gone, kept): (Vec<Held>, Vec<Held>) = std::mem::take(held)
                    .into_iter()
                    .partition(|h| h.vshard == vshard);
                released.extend(gone);
                *held = kept;
                !held.is_empty()
            });
            let mut reservations = Vec::new();
            inner.reservations.retain(|_, held| {
                let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(held)
                    .into_iter()
                    .partition(|(v, _)| *v == vshard);
                reservations.extend(gone);
                *held = kept;
                !held.is_empty()
            });
            (released, reservations)
        };
    }

    /// The number of entries whose writes hold keys.
    #[cfg(test)]
    fn held_entries(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .holds
            .len()
    }
}

#[cfg(test)]
#[path = "holds_tests.rs"]
mod tests;
