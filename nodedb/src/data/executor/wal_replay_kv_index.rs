// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the KV `RegisterIndex` / `DropIndex` secondary-index
//! records.
//!
//! Secondary index state (`KvEngine::indexes`) lives only in-process — there is
//! no durable catalog counterpart. This record is one of its two durable
//! records; the other is the KV checkpoint, which carries each collection's
//! registrations and their content in the same atomically published generation
//! as its rows. That is what makes gating this arm on the replay floor safe: a
//! floor is only ever installed by a generation that already holds every
//! registration at or below it, so a gated-out record is one the checkpoint has
//! already accounted for. See `kv_checkpoint`.
//!
//! Replay is
//! LSN-ordered, so every `kv_put` that preceded a `RegisterIndex` record has
//! already been applied to `self.tables` by the time it replays, exactly
//! mirroring what the live registration saw when it ran.
//!
//! `backfill` is encoded in the record (see `encode_kv_register_index`)
//! precisely because it cannot be inferred at replay time: it toggles
//! whether the live call scanned and populated the index from existing
//! rows, and a replay arm that guessed either way would diverge from
//! whichever choice the user actually made.

use super::core_loop::CoreLoop;
use crate::engine::kv::RegisterIndexParams;

impl CoreLoop {
    /// Try the `kv_register_index` / `kv_drop_index` record shapes in turn
    /// against one WAL payload. Returns `None` only when neither
    /// discriminator matches (caller tries the next candidate arm in
    /// `wal_replay/kv.rs`), otherwise `Some(puts)` from whichever arm decoded.
    pub(super) fn try_replay_kv_index(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        if let Some(applied) = self.try_replay_kv_register_index(
            payload,
            tenant_id,
            database_id,
            now_ms,
            record_lsn,
            tombstones,
        ) {
            return Some(applied);
        }
        self.try_replay_kv_drop_index(payload, tenant_id, database_id, record_lsn, tombstones)
    }

    /// Decode + tombstone-gate + replay one `kv_register_index` WAL record.
    ///
    /// Returns `None` when `payload` does not match the discriminator shape,
    /// otherwise `Some(count)` where `count` is the number of index entries
    /// created by `KvEngine::register_index` (`0` when tombstoned, when the
    /// field was already indexed, or when `backfill` is `false`).
    fn try_replay_kv_register_index(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, field, field_position, backfill) =
            zerompk::from_msgpack::<(&str, String, String, usize, bool)>(payload).ok()?;
        if disc != "kv_register_index" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }

        let backfilled = match self.kv_engine.register_index(RegisterIndexParams {
            database_id,
            tenant_id,
            collection: &collection,
            field: &field,
            field_position,
            backfill,
            now_ms,
        }) {
            Ok(count) => count,
            Err(error) => {
                self.replay_record_unapplied(
                    "kv",
                    "register_index_identity",
                    record_lsn,
                    &error.to_string(),
                );
                return Some(0);
            }
        };
        Some(backfilled)
    }

    /// Decode + tombstone-gate + replay one `kv_drop_index` WAL record.
    ///
    /// Returns `None` when `payload` does not match the discriminator shape,
    /// otherwise `Some(count)` where `count` is the number of index entries
    /// removed by `KvEngine::drop_index` (`0` when tombstoned or the field
    /// was not indexed).
    fn try_replay_kv_drop_index(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, field) =
            zerompk::from_msgpack::<(&str, String, String)>(payload).ok()?;
        if disc != "kv_drop_index" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }

        let dropped = self
            .kv_engine
            .drop_index(database_id, tenant_id, &collection, &field);
        Some(dropped)
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_index_tests.rs"]
mod tests;
