// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the KV `FieldSet` (HSET-style field merge) record.
//!
//! `wal_append_kv_op` logs `kv_field_set` as a delta record — the field
//! updates, not the post-merge document — because the Control Plane cannot
//! know the merged document before dispatch. Replay re-reads whatever value
//! is present in this core's KV engine at this point in LSN-ordered replay
//! and re-runs the exact same pure merge (`merge_field_updates`) the live
//! autocommit handler in `handlers/kv/field.rs` uses, so a staged value and
//! its durable replay never diverge. `merge_field_updates` encodes the
//! merged map in key order, so re-encoding is deterministic and
//! byte-identical to the live write given the same inputs.

use tracing::warn;

use super::core_loop::CoreLoop;
use super::handlers::kv::field_compute::merge_field_updates;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;

impl CoreLoop {
    /// Decode + tombstone-gate + replay one `kv_field_set` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_field_set`
    /// discriminator shape (caller tries the next candidate arm), otherwise
    /// `Some(puts)` — `1` if the merge and write applied, `0` if tombstoned,
    /// a SQL-UPDATE record replayed against a still-absent key, or the merge
    /// failed (a re-encode error against the previously-durable record,
    /// logged and skipped rather than fabricating a partial value).
    pub(super) fn try_replay_kv_field_set(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, key, updates, surrogate, if_present, declared) =
            zerompk::from_msgpack::<(
                &str,
                String,
                Vec<u8>,
                Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
                u32,
                bool,
                Vec<nodedb_physical::physical_plan::DeclaredColumn>,
            )>(payload)
            .ok()?;
        if disc != "kv_field_set" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }

        let current = self
            .kv_engine
            .get(database_id, tenant_id, &collection, &key, now_ms);
        // Mirrors the live decision in `execute_kv_field_set`: a SQL-UPDATE
        // record replayed against a key that is still absent is a no-op, not
        // a create.
        if if_present && current.is_none() {
            return Some(0);
        }
        let computed = match merge_field_updates(
            &collection,
            &key,
            current.as_deref(),
            &updates,
            // The columns the live merge re-typed under, which the record holds.
            &declared,
            if_present,
            &self.crs_context(),
        ) {
            Ok(c) => c,
            Err(e) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(&key),
                    ?e,
                    "WAL kv_field_set replay: field merge failed, skipping record"
                );
                return Some(0);
            }
        };

        if let Err(e) = self.kv_engine.without_table_quota(|kv| {
            kv.put_with_expiry(
                crate::engine::kv::KvPutParams {
                    database_id,
                    tenant_id,
                    collection: &collection,
                    key: &key,
                    value: &computed.new_value,
                    ttl_ms: 0,
                    now_ms,
                    surrogate: nodedb_types::Surrogate::new(surrogate),
                },
                crate::engine::kv::KvWriteExpiry::Preserve,
            )
        }) {
            self.replay_kv_write_refused("field_set", record_lsn, e);
            return Some(0);
        }
        self.sync_kv_key_search_replay(
            KvSearchTarget::new(database_id, tenant_id, &collection),
            &key,
            record_lsn,
        );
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
#[path = "wal_replay_kv_field_tests.rs"]
mod tests;
