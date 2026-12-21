// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the KV `kv_reap` record a replicated TTL reap appends.
//!
//! A reap is a resolved KV write the data group's leader proposed once the
//! key's TTL passed. The record names the expiry it reaps. Replay runs in log
//! order, so the key holds at this point exactly what it held when the live
//! apply ran. Replay reaps it only while it still holds that expiry, as the
//! live apply did, and ends the version at the same instant: the last
//! ordinal of the expiry millisecond. Replay and every replica reach one
//! state.

use super::core_loop::CoreLoop;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::search_index::{KvSearchTarget, kv_reap_ordinal};

impl CoreLoop {
    /// Decode + tombstone-gate + replay one `kv_reap` WAL record.
    ///
    /// Returns `None` when `payload` is no `kv_reap` record (the caller tries
    /// the next arm), otherwise `Some(applied)`: `1` when the key was reaped,
    /// `0` when tombstoned or when the key no longer holds the expiry.
    pub(super) fn try_replay_kv_reap(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, key, expire_at_ms) =
            zerompk::from_msgpack::<(&str, String, Vec<u8>, u64)>(payload).ok()?;
        if disc != "kv_reap" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        if self.claim_for_validation() {
            return Some(0);
        }
        let search_target = KvSearchTarget::new(database_id, tenant_id, &collection);
        let surrogate = self.kv_key_surrogate_for_search(search_target, &key);
        if self
            .kv_engine
            .reap_due(database_id, tenant_id, &collection, &key, expire_at_ms)
            .is_none()
        {
            return Some(0);
        }
        if let Some(s) = surrogate {
            self.remove_kv_row_search_replay(
                search_target,
                s,
                kv_reap_ordinal(expire_at_ms),
                record_lsn,
            );
        }
        self.note_replay_write(
            database_id,
            tenant_id,
            &collection,
            Some(KeyRepr::KvKey(Box::from(key.as_slice()))),
            record_lsn,
        );
        Some(1)
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_reap_tests.rs"]
mod tests;
