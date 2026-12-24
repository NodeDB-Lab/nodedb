// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the KV `InsertOnConflictUpdate` (`INSERT ... ON CONFLICT
//! DO UPDATE`) delta record.
//!
//! `wal_append_kv_op` logs this as a DELTA record — the pre-merge incoming
//! (`EXCLUDED`) `value` and the `updates` assignment list, not the
//! post-merge document — because the Control Plane cannot know the merged
//! row before dispatch. Replay re-reads whatever value is present in this
//! core's KV engine at this point in LSN-ordered replay and re-runs the
//! exact same RMW merge (`merge_kv_conflict_body`) the live handler in
//! `handlers/kv/crud/write_upsert.rs` uses, so a staged value and its
//! durable replay never diverge. A key absent at replay time installs
//! `value` verbatim, matching the live handler's insert branch.
//!
//! The record has one shape, `("kv_insert_on_conflict_update", collection,
//! key, value, ttl_ms, updates, expire_at_ms, surrogate)`. `expire_at_ms` is
//! the Control-Plane-resolved absolute instant, `None` when the write has no
//! TTL. `surrogate` is the identity the live handler binds the row to, and
//! replay binds the same one.

use tracing::warn;

use super::core_loop::CoreLoop;
use super::handlers::kv::conflict_merge::merge_kv_conflict_body;
use super::wal_replay_kv_incr::recorded_write_ms;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use nodedb_physical::physical_plan::{DeclaredColumn, UpdateValue};

/// Fields of a decoded `kv_insert_on_conflict_update` record, bundled so
/// [`CoreLoop::apply_replayed_insert_on_conflict_update`] stays under the
/// `too_many_arguments` clippy threshold (same convention as
/// `KvTransferFields` / `KvRegisterSortedIndexFields` in
/// `wal_dispatch_kv/encode.rs`).
struct ReplayedInsertOnConflictUpdate<'a> {
    database_id: u64,
    tenant_id: u64,
    now_ms: u64,
    record_lsn: u64,
    collection: &'a str,
    key: &'a [u8],
    value: &'a [u8],
    ttl_ms: u64,
    updates: &'a [(String, UpdateValue)],
    expire_at_ms: Option<u64>,
    surrogate: nodedb_types::Surrogate,
    /// The columns the live merge re-typed both branches under.
    declared: &'a [DeclaredColumn],
}

impl CoreLoop {
    /// Replay a `kv_insert_on_conflict_update` record. `None` when the payload
    /// is not one (the caller tries the next candidate arm in
    /// `wal_replay/kv.rs`).
    pub(super) fn try_replay_kv_insert_on_conflict_update(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, key, value, ttl_ms, updates, expire_at_ms, surrogate, declared) =
            zerompk::from_msgpack::<(
                &str,
                String,
                Vec<u8>,
                Vec<u8>,
                u64,
                Vec<(String, UpdateValue)>,
                Option<u64>,
                u32,
                Vec<DeclaredColumn>,
            )>(payload)
            .ok()?;
        // A record without the row's surrogate matches no shape; the KV pass
        // refuses it as unapplied.
        if disc != "kv_insert_on_conflict_update" || surrogate == 0 {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        Some(
            self.apply_replayed_insert_on_conflict_update(ReplayedInsertOnConflictUpdate {
                database_id,
                tenant_id,
                now_ms,
                record_lsn,
                collection: &collection,
                key: &key,
                value: &value,
                ttl_ms,
                updates: &updates,
                expire_at_ms,
                surrogate: nodedb_types::Surrogate::new(surrogate),
                declared: &declared,
            }),
        )
    }

    /// RMW + write-back through `merge_kv_conflict_body`, the exact post-image
    /// the live handler stores: the incoming `value` for an absent key, the
    /// merge for a present one. A
    /// merge failure is logged and the record is skipped rather than
    /// fabricating a value.
    fn apply_replayed_insert_on_conflict_update(
        &mut self,
        f: ReplayedInsertOnConflictUpdate<'_>,
    ) -> usize {
        let ReplayedInsertOnConflictUpdate {
            database_id,
            tenant_id,
            now_ms,
            record_lsn,
            collection,
            key,
            value,
            ttl_ms,
            updates,
            expire_at_ms,
            surrogate,
            declared,
        } = f;
        // A record that set a TTL merges at the live write's instant.
        let now_ms = recorded_write_ms(ttl_ms, expire_at_ms, now_ms);
        let existing_bytes = self
            .kv_engine
            .get(database_id, tenant_id, collection, key, now_ms);

        let stored_bytes = match merge_kv_conflict_body(
            existing_bytes.as_deref(),
            value,
            updates,
            declared,
            &self.crs_context(),
        ) {
            Ok(b) => b,
            Err(e) => {
                // A division/modulo-by-zero here can only come from a
                // record logged by a build that did not fail the
                // statement at execution time; a shape or decode error
                // means the durable bytes no longer hold what the record
                // expects. Either way the record is skipped, never
                // fabricated, and startup continues.
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(key),
                    ?e,
                    "WAL kv_insert_on_conflict_update replay: merge failed, skipping record"
                );
                return 0;
            }
        };

        let params = crate::engine::kv::KvPutParams {
            database_id,
            tenant_id,
            collection,
            key,
            value: &stored_bytes,
            ttl_ms,
            now_ms,
            surrogate,
        };
        let rule = match expire_at_ms {
            Some(instant) => crate::engine::kv::KvWriteExpiry::Absolute(instant),
            None => crate::engine::kv::KvWriteExpiry::Preserve,
        };
        let written = self
            .kv_engine
            .without_table_quota(|kv| kv.put_with_expiry(params, rule));
        if let Err(e) = written {
            self.replay_kv_write_refused("insert_on_conflict", record_lsn, e);
            return 0;
        }
        self.sync_kv_key_search_replay(
            KvSearchTarget::new(database_id, tenant_id, collection),
            key,
            record_lsn,
        );
        self.note_replay_write(
            database_id,
            tenant_id,
            collection,
            Some(KeyRepr::KvKey(Box::from(key))),
            record_lsn,
        );
        1
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_insert_conflict_tests.rs"]
mod tests;
