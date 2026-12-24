// SPDX-License-Identifier: BUSL-1.1

//! WAL replay and committed-redo install for the KV `Expire` / `Persist`
//! TTL-mutation records.
//!
//! `wal_append_kv_op` appends both records for autocommit writes. A
//! transaction's TTL-only writes reach its committed redo record in the same
//! shapes. Each record changes only the expiry of the value the key holds
//! when it applies, so a write committed between stage and install keeps its
//! value. At or below the KV checkpoint's replay floor the checkpoint already
//! carries each row's absolute `expire_at_ms`. The gate in
//! `skip_kv_replay_record` stops a TTL mutation from applying twice.
//!
//! `kv_expire` always carries the Control-Plane-resolved absolute
//! `expire_at_ms` (see `encode_kv_expire`'s doc comment for why `EXPIRE` has
//! no "no TTL" shape the way `PUT` does). Replay installs that instant
//! verbatim via `KvEngine::expire_with_absolute_expiry` rather than
//! recomputing `now_ms + ttl_ms` at replay time, which would drift the expiry
//! forward by the crash-to-restart delay.
//!
//! `kv_persist` clears a key's expiry and records no instant.
//!
//! A standalone record is appended before its apply, which refuses a TTL
//! change of an expired key. Replay judges liveness at the record's instant:
//! `expire_at_ms - ttl_ms` for `kv_expire`, the system ordinal for
//! `kv_persist`. A committed record and a record with no ordinal apply
//! without the check.
//!
//! Replay is LSN-ordered and the Control Plane serializes WAL appends per
//! vshard, so a `Persist` record can never precede the `Put`/`Expire` that
//! set the TTL it clears: by the time this record replays, every earlier-LSN
//! write to the same key has already been applied to `self.kv_engine`,
//! exactly mirroring the order the live write saw.

use tracing::warn;

use super::core_loop::CoreLoop;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use crate::data::executor::handlers::transaction::undo::UndoEntry;

impl CoreLoop {
    /// Decode + tombstone-gate + replay one `kv_expire` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_expire`
    /// discriminator shape (caller tries the next candidate arm), otherwise
    /// `Some(applied)` — `1` if the expiry was installed, `0` if tombstoned,
    /// or the key was absent or expired at this point in LSN order.
    /// `record_ms` is `Some` for a record whose liveness replay judges.
    ///
    /// An absent key here is not an error: replay is LSN-ordered and writes
    /// to a given key replay in the same order the live system applied them,
    /// so if the key is absent at this point, the original live `EXPIRE`
    /// would have failed identically (`execute_kv_expire` responds
    /// `NotFound`). It is `warn!` + skip rather than a panic — the record
    /// is not malformed, the target key just does not exist.
    pub(super) fn try_replay_kv_expire(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
        record_ms: Option<u64>,
    ) -> Option<usize> {
        let (disc, collection, key, ttl_ms, expire_at_ms) =
            zerompk::from_msgpack::<(&str, String, Vec<u8>, u64, u64)>(payload).ok()?;
        if disc != "kv_expire" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        if self.claim_for_validation() {
            return Some(0);
        }
        let written_ms = record_ms.map(|_| expire_at_ms.saturating_sub(ttl_ms));
        if self.kv_row_expired_at(database_id, tenant_id, &collection, &key, written_ms) {
            warn!(
                core = self.core_id,
                collection = %collection,
                key = %String::from_utf8_lossy(&key),
                "WAL kv_expire replay: key expired at the record's instant, skipping record"
            );
            return Some(0);
        }
        self.record_kv_ttl_undo(database_id, tenant_id, &collection, &key);

        let search_target = KvSearchTarget::new(database_id, tenant_id, &collection);
        let immediate_surrogate = if ttl_ms == 0 {
            self.kv_key_surrogate_for_search(search_target, &key)
        } else {
            None
        };
        let applied = self.kv_engine.expire_with_absolute_expiry(
            database_id,
            tenant_id,
            &collection,
            &key,
            expire_at_ms,
        );
        if !applied {
            warn!(
                core = self.core_id,
                collection = %collection,
                key = %String::from_utf8_lossy(&key),
                "WAL kv_expire replay: key absent at this point in LSN order, skipping record"
            );
            return Some(0);
        }
        if let Some(s) = immediate_surrogate {
            let sys_to = self.bitemporal_ordinal();
            self.remove_kv_row_search_replay(search_target, s, sys_to, record_lsn);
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

    /// Decode + tombstone-gate + replay one `kv_persist` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_persist`
    /// discriminator shape (caller tries the next candidate arm), otherwise
    /// `Some(applied)` — `1` if the expiry was cleared, `0` if tombstoned or
    /// the key was absent or expired at this point in LSN order (same no-op
    /// rationale as `try_replay_kv_expire`). `record_ms` is `Some` for a record
    /// whose liveness replay judges.
    pub(super) fn try_replay_kv_persist(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
        record_ms: Option<u64>,
    ) -> Option<usize> {
        let (disc, collection, key) =
            zerompk::from_msgpack::<(&str, String, Vec<u8>)>(payload).ok()?;
        if disc != "kv_persist" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        if self.claim_for_validation() {
            return Some(0);
        }
        if self.kv_row_expired_at(database_id, tenant_id, &collection, &key, record_ms) {
            warn!(
                core = self.core_id,
                collection = %collection,
                key = %String::from_utf8_lossy(&key),
                "WAL kv_persist replay: key expired at the record's instant, skipping record"
            );
            return Some(0);
        }
        self.record_kv_ttl_undo(database_id, tenant_id, &collection, &key);

        let applied = self
            .kv_engine
            .persist_for_replay(database_id, tenant_id, &collection, &key);
        if !applied {
            warn!(
                core = self.core_id,
                collection = %collection,
                key = %String::from_utf8_lossy(&key),
                "WAL kv_persist replay: key absent at this point in LSN order, skipping record"
            );
            return Some(0);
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

impl CoreLoop {
    /// Whether the stored row of `key` is expired at `instant_ms`. `false`
    /// with no instant to judge at.
    fn kv_row_expired_at(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        instant_ms: Option<u64>,
    ) -> bool {
        let Some(instant_ms) = instant_ms else {
            return false;
        };
        self.kv_engine
            .get_ttl_meta(database_id, tenant_id, collection, key)
            .is_some_and(|meta| meta.has_ttl && instant_ms >= meta.expire_at_ms)
    }

    /// In the install pass of a committed-redo apply, record the undo that
    /// reverses a TTL change exactly. The change ends the key's live version
    /// into history, so the undo reinstalls the whole stored version at its
    /// own start. A key that stores no live version records nothing: the
    /// TTL change finds no key either.
    fn record_kv_ttl_undo(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
    ) {
        if !self.recording_redo_undo() {
            return;
        }
        let Some(image) = self
            .kv_engine
            .stored_image(database_id, tenant_id, collection, key)
        else {
            return;
        };
        self.record_redo_undo([UndoEntry::KvPut {
            collection: collection.to_string(),
            key: key.to_vec(),
            prior: Some(image),
        }]);
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_expiry_tests.rs"]
mod tests;
