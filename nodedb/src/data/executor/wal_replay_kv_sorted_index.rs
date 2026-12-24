// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the KV `RegisterSortedIndex` / `DropSortedIndex` records.
//!
//! `SortedIndexManager` (`engine/kv/sorted_index/manager.rs`) lives only
//! in-process — there is no durable catalog counterpart. This record is one of a
//! registered sorted index's (leaderboard's) two durable records; the other is
//! the KV checkpoint, which carries each collection's registrations and their
//! tree content in the same atomically published generation as its rows. That is
//! what makes gating this arm on the replay floor safe: a floor is only ever
//! installed by a generation that already holds every registration at or below
//! it, so a gated-out record is one the checkpoint has already accounted for.
//! See `kv_checkpoint`.
//!
//! Replay is LSN-ordered, so every
//! `kv_put` that preceded a `kv_register_sorted_index` record has already
//! been applied to `self.tables` by the time it replays, exactly mirroring
//! what the live registration saw when it ran (same backfill semantics as
//! `wal_replay_kv_index.rs`).
//!
//! `kv_register_sorted_index` carries `collection`, so it is tombstone-gated
//! like every other arm. `kv_drop_sorted_index` carries only `index_name` —
//! there is nothing to gate on directly. This is safe: if the owning
//! collection was tombstoned, the earlier `kv_register_sorted_index` record
//! for it was itself gated out during replay, so `sorted_indexes` never
//! gained the entry in the first place, and replaying the drop against a
//! nonexistent entry is a harmless no-op.

use tracing::warn;

use super::core_loop::CoreLoop;
use super::handlers::kv::sorted_index_compute::{
    BuildSortedIndexDefParams, build_sorted_index_def,
};

impl CoreLoop {
    /// Decode + tombstone-gate + replay one `kv_register_sorted_index` WAL
    /// record.
    ///
    /// Returns `None` when `payload` does not match the discriminator shape
    /// (caller tries the next candidate arm in `wal_replay/kv.rs`), otherwise
    /// `Some(count)` where `count` is the number of entries backfilled by
    /// `KvEngine::register_sorted_index_at` (`0` when tombstoned or the record
    /// is malformed).
    pub(super) fn try_replay_kv_register_sorted_index(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (
            disc,
            collection,
            index_name,
            sort_columns,
            key_column,
            window_type,
            window_timestamp_column,
            window_start_ms,
            window_end_ms,
        ) = zerompk::from_msgpack::<(
            &str,
            String,
            String,
            Vec<(String, String)>,
            String,
            String,
            String,
            u64,
            u64,
        )>(payload)
        .ok()?;
        if disc != "kv_register_sorted_index" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }

        let def = match build_sorted_index_def(BuildSortedIndexDefParams {
            collection: &collection,
            index_name: &index_name,
            sort_columns: &sort_columns,
            key_column: &key_column,
            window_type: &window_type,
            window_timestamp_column: &window_timestamp_column,
            window_start_ms,
            window_end_ms,
        }) {
            Ok(def) => def,
            Err(e) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    index_name = %index_name,
                    ?e,
                    "WAL kv_register_sorted_index replay: malformed record, skipping"
                );
                return Some(0);
            }
        };

        let backfilled = match self.kv_engine.register_sorted_index_at(
            database_id,
            tenant_id,
            &collection,
            def,
            now_ms,
        ) {
            Ok(count) => count,
            Err(error) => {
                self.replay_record_unapplied(
                    "kv",
                    "register_sorted_index_identity",
                    record_lsn,
                    &error.to_string(),
                );
                return Some(0);
            }
        };
        Some(backfilled as usize)
    }

    /// Decode + replay one `kv_drop_sorted_index` WAL record.
    ///
    /// Returns `None` when `payload` does not match the discriminator shape,
    /// otherwise `Some(count)` — `1` if the index existed and was removed by
    /// `KvEngine::drop_sorted_index`, `0` if it did not exist. No tombstone
    /// gate: see the module-level doc comment for why the register arm's
    /// gate already covers this case.
    pub(super) fn try_replay_kv_drop_sorted_index(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
    ) -> Option<usize> {
        let (disc, index_name) = zerompk::from_msgpack::<(&str, String)>(payload).ok()?;
        if disc != "kv_drop_sorted_index" {
            return None;
        }

        let dropped = self
            .kv_engine
            .drop_sorted_index(database_id, tenant_id, &index_name);
        Some(usize::from(dropped))
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_sorted_index_tests.rs"]
mod tests;
