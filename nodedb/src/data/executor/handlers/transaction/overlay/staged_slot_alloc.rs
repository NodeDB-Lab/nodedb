// SPDX-License-Identifier: BUSL-1.1

//! Collision-free staging slot allocation and WAL surrogate overrides.
//!
//! Normally a staged row's overlay slot IS its durable WAL surrogate. When a
//! caller supplies no surrogate or two distinct rows share a surrogate
//! (a columnar key inserted again after its row left the slot, or colliding
//! surrogates across KV keys), staging allocates a deterministic unused slot starting at
//! [`SYNTHETIC_SLOT_START`] and records the real durable surrogate in
//! `wal_surrogate_by_slot` so COMMIT resolve emits the exact planned identity.

use std::borrow::Cow;

use nodedb_types::RowIdentity;

use super::staged::{CollKey, Staged, TxnOverlay};

/// First synthetic staging slot allocated on collision or absent surrogate.
/// Kept in the upper half of `u32` so low sequential planner surrogates do
/// not overlap in the common path.
const SYNTHETIC_SLOT_START: u32 = 0x8000_0001;

impl TxnOverlay {
    /// Whether `slot` already holds any staged mutation, TTL delta, valid-time
    /// interval, displaced columnar base key, or WAL surrogate remap.
    pub fn slot_occupied(&self, coll_key: &CollKey, slot: u32) -> crate::Result<bool> {
        self.guard()?;
        let Some(overlay) = self.collections.get(coll_key) else {
            return Ok(false);
        };
        let reader = self.space.reader();
        Ok(overlay.by_surrogate.contains(&slot, reader)?
            || overlay.ttl_by_surrogate.contains(&slot, reader)?
            || overlay.valid_by_surrogate.contains(&slot, reader)?
            || overlay.base_pk_by_surrogate.contains(&slot, reader)?
            || overlay.wal_surrogate_by_slot.contains(&slot, reader)?)
    }

    /// Allocate a deterministic, non-zero, collision-free staging slot for
    /// `coll_key`.
    pub fn allocate_slot(&mut self, coll_key: &CollKey) -> crate::Result<u32> {
        self.guard()?;
        let reader = self.space.reader();
        let overlay = self.collections.entry(coll_key.clone()).or_default();
        let mut candidate = overlay.next_synthetic_slot.max(SYNTHETIC_SLOT_START);
        for _ in 0..u32::MAX {
            if candidate == 0 {
                candidate = SYNTHETIC_SLOT_START;
            }
            let busy = overlay.by_surrogate.contains(&candidate, reader)?
                || overlay.ttl_by_surrogate.contains(&candidate, reader)?
                || overlay.valid_by_surrogate.contains(&candidate, reader)?
                || overlay.base_pk_by_surrogate.contains(&candidate, reader)?
                || overlay.wal_surrogate_by_slot.contains(&candidate, reader)?;
            let next = candidate.wrapping_add(1);
            if !busy {
                overlay.next_synthetic_slot = if next == 0 {
                    SYNTHETIC_SLOT_START
                } else {
                    next
                };
                return Ok(candidate);
            }
            candidate = next;
        }
        Err(crate::Error::Internal {
            detail: format!("exhausted staging slots for collection '{}'", coll_key.2),
        })
    }

    /// Durable WAL surrogate assigned to staging `slot`, returning `slot` when
    /// no override was recorded.
    pub fn wal_surrogate(&self, coll_key: &CollKey, slot: u32) -> crate::Result<u32> {
        self.guard()?;
        let Some(overlay) = self.collections.get(coll_key) else {
            return Ok(slot);
        };
        Ok(overlay
            .wal_surrogate_by_slot
            .get(&slot, self.space.reader())?
            .map_or(slot, Cow::into_owned))
    }

    /// Stage a put into `slot` while recording `wal_surrogate` for COMMIT resolve.
    pub fn insert_put_with_wal_surrogate(
        &mut self,
        coll_key: CollKey,
        slot: u32,
        doc_id: &RowIdentity,
        body: Vec<u8>,
        wal_surrogate: u32,
    ) -> crate::Result<()> {
        self.stage_value_with_wal_surrogate(
            coll_key,
            slot,
            doc_id,
            Staged::Put(body),
            wal_surrogate,
        )
    }

    /// Stage a tombstone into `slot` while recording `wal_surrogate` for COMMIT resolve.
    pub fn insert_tombstone_with_wal_surrogate(
        &mut self,
        coll_key: CollKey,
        slot: u32,
        doc_id: &RowIdentity,
        wal_surrogate: u32,
    ) -> crate::Result<()> {
        self.stage_value_with_wal_surrogate(
            coll_key,
            slot,
            doc_id,
            Staged::Tombstone,
            wal_surrogate,
        )
    }

    fn stage_value_with_wal_surrogate(
        &mut self,
        coll_key: CollKey,
        slot: u32,
        doc_id: &RowIdentity,
        value: Staged,
        wal_surrogate: u32,
    ) -> crate::Result<()> {
        let seq = self.record_undo(&coll_key, slot, doc_id)?;
        let reader = self.space.reader();
        let overlay = self.collections.entry(coll_key).or_default();
        overlay.by_surrogate.insert(slot, value, seq);
        overlay
            .doc_id_to_surrogate
            .insert(doc_id.clone(), slot, seq);
        if wal_surrogate != slot || overlay.wal_surrogate_by_slot.contains(&slot, reader)? {
            overlay
                .wal_surrogate_by_slot
                .insert(slot, wal_surrogate, seq);
        }
        if let Some(cache) = overlay.staged_unique.get_mut().as_mut() {
            cache.dirty.insert(slot);
        }
        self.spill_past_threshold()
    }
}

#[cfg(test)]
#[path = "staged_slot_alloc_tests.rs"]
mod tests;
