// SPDX-License-Identifier: BUSL-1.1

//! Replay arm for a restored KV key (`crate::wal::KvRestoreRedo`).
//!
//! A RESTORE re-issues each KV key with every version its backup holds. The
//! live row installs at the ordinal its value was set at, with its absolute
//! expiry. Each ended version installs with its own interval. The ordinals
//! come from the record, never from the apply, so every replica and every
//! replay installs the same versions, and a read at any cut answers as it
//! answered on the source.
//!
//! A record with `reassert_at` sets the backup's current state again at that
//! ordinal: the live row again, or a delete of the destination's live row.
//!
//! The arm is idempotent: the live row at its own ordinal replaces itself in
//! place, and an ended version the key already holds installs once.
//!
//! A clone copy (`clone_copy`) installs only where the key holds no version,
//! live or ended. The check reads the state the record applies over, so
//! every replica and every replay decides alike.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::engine::kv::history::HistoryVersion;
use crate::wal::{KvRestoreLive, KvRestoreRedo};
use nodedb_types::Surrogate;

use super::kv_put::KvReplayRecord;

impl CoreLoop {
    /// Replay a restored KV key. `None` when the payload is not one.
    /// `Some(0)` when the record was recognized and not applied.
    pub(in crate::data::executor) fn try_replay_kv_restore(
        &mut self,
        rec: &KvReplayRecord<'_>,
        tombstones: &nodedb_wal::DatabaseTombstones<'_>,
    ) -> Option<usize> {
        let KvReplayRecord {
            payload,
            tenant_id,
            database_id,
            now_ms,
            record_lsn,
        } = *rec;
        let KvRestoreRedo {
            collection,
            key,
            surrogate,
            live,
            history,
            reassert_at,
            clone_copy,
        } = KvRestoreRedo::decode(payload)?;

        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        // A restored key names a bound row. One under `ZERO` is refused.
        let surrogate = Surrogate::new(surrogate);
        if surrogate == Surrogate::ZERO {
            self.replay_record_unapplied(
                "kv",
                "restore_identity",
                record_lsn,
                &format!("restored KV key of '{collection}' carries no surrogate"),
            );
            return Some(0);
        }
        let versions: Vec<HistoryVersion> = history
            .into_iter()
            .map(|v| HistoryVersion {
                sys_from: v.sys_from,
                sys_to: v.sys_to,
                value: v.value,
                expire_at_ms: v.expire_at_ms,
                surrogate,
            })
            .collect();
        if let Err(conflict) =
            self.kv_engine
                .check_collection_identity(database_id, tenant_id, &collection)
        {
            self.replay_record_unapplied(
                "kv",
                "restore_identity",
                record_lsn,
                &conflict.to_string(),
            );
            return Some(0);
        }
        // The ended versions merge only where they overlap nothing the key
        // holds. The live row's install truncates no interval a restored
        // version reaches, since every one ends at or below the live row's
        // start, so this check before any write gives the install's verdict.
        if let Err(overlap) = self.kv_engine.merge_key_history(
            database_id,
            tenant_id,
            &collection,
            &key,
            versions.clone(),
        ) {
            self.replay_record_unapplied("kv", "restore_overlap", record_lsn, &overlap.to_string());
            return Some(0);
        }
        if self.claim_for_validation() {
            return Some(0);
        }
        // A write into the clone wins over a copy of its source key.
        if clone_copy && self.kv_key_holds_a_version(database_id, tenant_id, &collection, &key) {
            return Some(0);
        }
        if self.recording_redo_undo() {
            // Rollback runs the log in reverse: the live row comes back
            // first, then the history it found.
            let prior_history =
                self.kv_engine
                    .key_history(database_id, tenant_id, &collection, &key);
            let prior = self
                .kv_engine
                .stored_image(database_id, tenant_id, &collection, &key);
            self.record_redo_undo([
                UndoEntry::KvHistory {
                    collection: collection.clone(),
                    key: key.clone(),
                    prior: prior_history,
                },
                UndoEntry::KvPut {
                    collection: collection.clone(),
                    key: key.clone(),
                    prior,
                },
            ]);
        }

        let target = RestoredKey {
            database_id,
            tenant_id,
            collection: &collection,
            key: &key,
            now_ms,
            surrogate,
        };
        if let Some(live) = &live {
            let restored =
                self.kv_engine
                    .restore_live_row(target.put(live), live.expire_at_ms, live.sys_from);
            if let Err(e) = restored {
                self.replay_kv_write_refused("restore", record_lsn, e);
                return Some(0);
            }
        }
        if let Err(error) =
            self.kv_engine
                .restore_key_history(database_id, tenant_id, &collection, &key, versions)
        {
            let stage = match error {
                crate::engine::kv::KvRestoreHistoryError::Overlap(_) => "restore_overlap",
                crate::engine::kv::KvRestoreHistoryError::IdentityConflict(_) => "restore_identity",
            };
            self.replay_record_unapplied("kv", stage, record_lsn, &error.to_string());
            return Some(0);
        }
        // The destination held the key past the backup's newest version: the
        // backup's current state is set again above it.
        let search_target = KvSearchTarget::new(database_id, tenant_id, &collection);
        if let Some(ordinal) = reassert_at {
            match &live {
                Some(live) => {
                    let set_again = self.kv_engine.restore_live_row(
                        target.put(live),
                        live.expire_at_ms,
                        ordinal,
                    );
                    if let Err(e) = set_again {
                        self.replay_kv_write_refused("restore", record_lsn, e);
                        return Some(0);
                    }
                    self.sync_kv_key_search_replay(search_target, &key, record_lsn);
                }
                None => {
                    let prior_surrogate = self.kv_key_surrogate_for_search(search_target, &key);
                    self.kv_engine.end_live_row_at(
                        database_id,
                        tenant_id,
                        &collection,
                        &key,
                        ordinal,
                    );
                    if let Some(s) = prior_surrogate {
                        self.remove_kv_row_search_replay(search_target, s, ordinal, record_lsn);
                    }
                }
            }
        } else if live.is_some() {
            self.sync_kv_key_search_replay(search_target, &key, record_lsn);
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
    /// Whether `key` holds any version: a live row, an expired row not yet
    /// reaped, or an ended version.
    fn kv_key_holds_a_version(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
    ) -> bool {
        self.kv_engine
            .stored_image(database_id, tenant_id, collection, key)
            .is_some()
            || !self
                .kv_engine
                .key_history(database_id, tenant_id, collection, key)
                .is_empty()
    }
}

/// The key a restored KV record installs.
struct RestoredKey<'a> {
    database_id: u64,
    tenant_id: u64,
    collection: &'a str,
    key: &'a [u8],
    now_ms: u64,
    surrogate: Surrogate,
}

impl<'a> RestoredKey<'a> {
    /// The put that installs `live` under the key.
    fn put(&self, live: &'a KvRestoreLive) -> crate::engine::kv::KvPutParams<'a> {
        crate::engine::kv::KvPutParams {
            database_id: self.database_id,
            tenant_id: self.tenant_id,
            collection: self.collection,
            key: self.key,
            value: &live.value,
            // Unused by the absolute-expiry path.
            ttl_ms: 0,
            now_ms: self.now_ms,
            surrogate: self.surrogate,
        }
    }
}

#[cfg(test)]
#[path = "kv_restore_tests.rs"]
mod tests;
