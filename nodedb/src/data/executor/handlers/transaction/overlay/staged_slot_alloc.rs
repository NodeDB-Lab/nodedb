// SPDX-License-Identifier: BUSL-1.1

//! Collision-free staging slot allocation and WAL surrogate overrides.
//!
//! Normally a staged row's overlay slot IS its durable WAL surrogate. When a
//! caller supplies no surrogate or two distinct rows share a surrogate
//! (reused columnar surrogates across PK moves, or colliding surrogates across
//! KV keys), staging allocates a deterministic unused slot starting at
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
        self.spill_past_threshold()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::handlers::spill::tiered::SpillSpace;
    use crate::types::{DatabaseId, TenantId};

    fn coll() -> CollKey {
        (DatabaseId::new(1), TenantId::new(1), "k".to_string())
    }

    fn id(name: &str) -> RowIdentity {
        RowIdentity::from_user_key(name)
    }

    #[test]
    fn allocate_slot_skips_occupied_slots_and_preserves_wal_surrogate_across_spill() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut overlay = TxnOverlay::with_spill(SpillSpace::new(dir.path().join("txn"), "doc", 0));
        let ck = coll();

        overlay
            .insert_put(ck.clone(), 5, &id("a"), vec![1])
            .expect("stage a");
        assert!(overlay.slot_occupied(&ck, 5).expect("occupied"));
        assert!(!overlay.slot_occupied(&ck, 6).expect("free"));

        let s1 = overlay.allocate_slot(&ck).expect("alloc s1");
        let s2 = overlay.allocate_slot(&ck).expect("alloc s2");
        assert_ne!(s1, s2);
        assert_ne!(s1, 0);
        assert_ne!(s2, 0);

        overlay
            .insert_put_with_wal_surrogate(ck.clone(), s1, &id("b"), vec![2], 5)
            .expect("stage b");
        assert_eq!(overlay.wal_surrogate(&ck, 5).expect("a wal"), 5);
        assert_eq!(overlay.wal_surrogate(&ck, s1).expect("b wal"), 5);

        let marker = overlay.journal_len();
        overlay
            .insert_put_with_wal_surrogate(ck.clone(), s1, &id("b"), vec![3], 9)
            .expect("overwrite wal");
        assert_eq!(overlay.wal_surrogate(&ck, s1).expect("updated wal"), 9);

        overlay.rollback_to(marker).expect("rollback");
        assert_eq!(overlay.wal_surrogate(&ck, s1).expect("restored wal"), 5);
    }
}
