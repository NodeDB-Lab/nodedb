// SPDX-License-Identifier: BUSL-1.1

//! Each mirror link's hold on this cluster's Raft logs.
//!
//! A pin keeps every log entry above its link's acked position, so a mirror
//! resumes where it stopped. The pins replicate through the metadata group, and
//! every node follows them here through the synchronous post-apply. Each group
//! has one compaction ceiling on this node: the lowest position any live pin
//! holds. A group a live pin never acked is held whole.
//!
//! A retained log lives in memory, so a pin has two bounds. A pin past its age
//! or past its bytes on any replica expires: compaction resumes, and the link's
//! next fetch answers `PinExpired`.
//!
//! `GroupStatus::retained_bytes` counts entry bytes alone. Every retained entry
//! also costs its own header and an allocator slot, which dominate when entries
//! are small, so the bound charges them too (see [`retained_cost`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use nodedb_cluster::GroupStatus;
use nodedb_cluster::calvin::SEQUENCER_GROUP_ID;
use nodedb_raft::message::LogEntry;
use nodedb_types::config::tuning::MirrorTuning;
use nodedb_types::{MirrorPin, MirrorPinState};

use crate::control::security::catalog::SystemCatalog;

/// The owner name of a pin's ceiling on a group's log compaction.
pub const PIN_CEILING: &str = "mirror_pin";

/// What the allocator adds to one entry's data buffer, on average.
const ENTRY_ALLOCATION_BYTES: u64 = 16;

/// The memory `status`'s replica holds for its log: the entry bytes, plus each
/// retained entry's header and allocator slot.
pub fn retained_cost(status: &GroupStatus) -> u64 {
    let entries = status.last_log_index.saturating_sub(status.snapshot_index);
    let per_entry = std::mem::size_of::<LogEntry>() as u64 + ENTRY_ALLOCATION_BYTES;
    status
        .retained_bytes
        .saturating_add(entries.saturating_mul(per_entry))
}

/// Why a pin expires. The pure decision over one node's replicas.
///
/// A pin past its age expires. A replica past its byte bound expires the live
/// pin that holds it lowest, when that pin holds back compaction at all. The
/// next pass takes the next lowest, if the replica is still over.
pub fn pins_to_expire(
    pins: &[MirrorPin],
    statuses: &[GroupStatus],
    now_ms: u64,
    tuning: &MirrorTuning,
) -> Vec<u64> {
    let max_age_ms = tuning.max_pin_age_secs.saturating_mul(1_000);
    let live = || {
        pins.iter()
            .filter(|pin| matches!(pin.state, MirrorPinState::Live))
    };
    let mut expired: Vec<u64> = live()
        .filter(|pin| now_ms.saturating_sub(pin.acked_ms) > max_age_ms)
        .map(|pin| pin.link_id)
        .collect();
    for status in statuses {
        if status.group_id == SEQUENCER_GROUP_ID
            || retained_cost(status) <= tuning.max_pinned_bytes_per_group
        {
            continue;
        }
        let lowest = live()
            .filter(|pin| !expired.contains(&pin.link_id))
            .min_by_key(|pin| pin.ceiling(status.group_id));
        if let Some(pin) = lowest
            && pin.ceiling(status.group_id) < status.last_applied
        {
            expired.push(pin.link_id);
        }
    }
    expired
}

/// Every link's pin on this node, and one compaction ceiling per group.
#[derive(Debug, Default)]
pub struct MirrorPinTable {
    inner: RwLock<PinState>,
    /// Wakes every sync write when a pin changes.
    changes: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct PinState {
    pins: HashMap<u64, MirrorPin>,
    ceilings: HashMap<u64, Arc<AtomicU64>>,
}

impl PinState {
    /// The lowest index of `group_id` any pin holds, `u64::MAX` for none.
    fn ceiling(&self, group_id: u64) -> u64 {
        self.pins
            .values()
            .map(|pin| pin.ceiling(group_id))
            .min()
            .unwrap_or(u64::MAX)
    }

    fn publish(&self) {
        for (group_id, ceiling) in &self.ceilings {
            ceiling.store(self.ceiling(*group_id), Ordering::Release);
        }
    }
}

impl MirrorPinTable {
    fn write(&self) -> std::sync::RwLockWriteGuard<'_, PinState> {
        self.inner.write().unwrap_or_else(|p| p.into_inner())
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, PinState> {
        self.inner.read().unwrap_or_else(|p| p.into_inner())
    }

    /// Follow one applied pin, merged as the catalog merged it.
    pub fn apply(&self, pin: &MirrorPin) {
        let mut state = self.write();
        let next = state
            .pins
            .get(&pin.link_id)
            .map_or_else(|| pin.clone(), |held| held.merged(pin));
        state.pins.insert(pin.link_id, next);
        state.publish();
        self.changes.notify_waiters();
    }

    /// Follow one applied pin removal.
    pub fn remove(&self, link_id: u64) {
        let mut state = self.write();
        state.pins.remove(&link_id);
        state.publish();
        self.changes.notify_waiters();
    }

    /// Follow one applied database drop.
    pub fn source_dropped(&self, database: u64) {
        let mut state = self.write();
        for pin in state.pins.values_mut() {
            if pin.database == database {
                pin.state = MirrorPinState::SourceDropped;
            }
        }
        state.publish();
        self.changes.notify_waiters();
    }

    /// Replace the table with what `catalog` holds.
    pub fn load_from_catalog(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        let pins = catalog.list_mirror_pins()?;
        let mut state = self.write();
        state.pins = pins.into_iter().map(|pin| (pin.link_id, pin)).collect();
        state.publish();
        Ok(())
    }

    /// The pin of `link_id`.
    pub fn get(&self, link_id: u64) -> Option<MirrorPin> {
        self.read().pins.get(&link_id).cloned()
    }

    /// Every pin on this node.
    pub fn all(&self) -> Vec<MirrorPin> {
        self.read().pins.values().cloned().collect()
    }

    /// Whether a committed write on `database` waits for a sync mirror.
    pub fn holds_sync(&self, database: u64) -> bool {
        self.read()
            .pins
            .values()
            .any(|pin| pin.database == database && pin.holds_sync())
    }

    /// Whether every sync mirror of `database` confirmed `ordinal`.
    pub fn sync_confirmed(&self, database: u64, ordinal: i64) -> bool {
        self.read()
            .pins
            .values()
            .filter(|pin| pin.database == database && pin.holds_sync())
            .all(|pin| pin.acked_ordinal >= ordinal)
    }

    /// Resolves at the next pin change.
    pub fn changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.changes.notified()
    }

    /// Whether any link holds a live pin.
    pub fn any_live(&self) -> bool {
        self.read()
            .pins
            .values()
            .any(|pin| matches!(pin.state, MirrorPinState::Live))
    }

    /// The compaction ceiling of `group_id`. First use creates it at the bound
    /// the pins hold.
    pub fn ceiling_for(&self, group_id: u64) -> Arc<AtomicU64> {
        let mut state = self.write();
        let value = state.ceiling(group_id);
        Arc::clone(
            state
                .ceilings
                .entry(group_id)
                .or_insert_with(|| Arc::new(AtomicU64::new(value))),
        )
    }

    /// Whether `group_id`'s ceiling exists on this node.
    pub fn has_ceiling(&self, group_id: u64) -> bool {
        self.read().ceilings.contains_key(&group_id)
    }
}

#[cfg(test)]
#[path = "pins_tests.rs"]
mod tests;
