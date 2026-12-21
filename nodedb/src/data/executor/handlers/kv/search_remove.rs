// SPDX-License-Identifier: BUSL-1.1

//! Vector and full-text index removal, truncate, expiry reap, and replay
//! cleanup helpers for KV collections.

use std::collections::HashSet;

use nodedb_types::{StorageKey, Surrogate};

use super::search_index::KvSearchTarget;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::point::apply_put::VectorIndexDelta;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::task::ExecutionTask;
use crate::engine::sparse::inverted::IndexDocScope;
use crate::types::{DatabaseId, TenantId};

/// System-time ordinal at which a KV TTL reap ends its version.
pub(in crate::data::executor) fn kv_reap_ordinal(expire_at_ms: u64) -> i64 {
    nodedb_types::ms_to_ordinal_upper(i64::try_from(expire_at_ms).unwrap_or(i64::MAX))
}

impl CoreLoop {
    /// Capture a pre-mutation `KvPut` undo entry for `key`.
    pub(in crate::data::executor) fn kv_put_undo_entry(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> UndoEntry {
        UndoEntry::KvPut {
            collection: target.collection.to_string(),
            key: key.to_vec(),
            prior: self.kv_engine.stored_image(
                target.database_id,
                target.tid,
                target.collection,
                key,
            ),
        }
    }

    /// Capture the pre-mutation image of `key` into an undo log when `target`
    /// maintains vector or FTS indexes.
    pub(in crate::data::executor) fn begin_kv_search_undo(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> Vec<UndoEntry> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Vec::new();
        }
        vec![self.kv_put_undo_entry(target, key)]
    }

    /// Capture one pre-mutation `KvPut` undo entry per distinct key in
    /// `entries` when `target` maintains vector or FTS indexes.
    pub(in crate::data::executor) fn begin_kv_batch_search_undo(
        &self,
        target: KvSearchTarget<'_>,
        entries: &[(Vec<u8>, Vec<u8>)],
    ) -> Vec<UndoEntry> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Vec::new();
        }
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(entries.len());
        let mut undo = Vec::with_capacity(entries.len());
        for (key, _) in entries {
            if seen.insert(key.as_slice()) {
                undo.push(self.kv_put_undo_entry(target, key));
            }
        }
        undo
    }

    /// Capture a pre-delete undo entry for `key` when `key` has a live row.
    pub(in crate::data::executor) fn kv_delete_search_undo(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> Option<UndoEntry> {
        self.kv_engine
            .stored_image(target.database_id, target.tid, target.collection, key)
            .map(|prior| UndoEntry::KvDelete {
                collection: target.collection.to_string(),
                key: key.to_vec(),
                prior,
            })
    }

    /// Reverse `undo` and return `error` (or a rollback failure if undo failed).
    pub(in crate::data::executor) fn rollback_kv_error(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        undo: Vec<UndoEntry>,
        error: crate::Error,
    ) -> Response {
        let rollback = self.undo_memory_effects(did, tid, undo);
        self.response_error(task, abort_error(error, rollback))
    }

    /// Maintain `target`'s search indexes for `key`, rolling back `undo` (and
    /// returning the error response) if search indexing fails.
    pub(in crate::data::executor) fn sync_kv_key_search_or_rollback(
        &mut self,
        task: &ExecutionTask,
        target: KvSearchTarget<'_>,
        key: &[u8],
        mut undo: Vec<UndoEntry>,
    ) -> Result<(), Response> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Ok(());
        }
        if let Err(e) = self.sync_kv_key_search(target, key, Some(&mut undo)) {
            return Err(self.rollback_kv_error(task, target.database_id, target.tid, undo, e));
        }
        Ok(())
    }

    /// Capture the live surrogate of `key` before a delete or reap when
    /// `target` maintains vector or FTS indexes.
    pub(in crate::data::executor) fn kv_key_surrogate_for_search(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> Option<Surrogate> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return None;
        }
        self.kv_engine
            .stored_image(target.database_id, target.tid, target.collection, key)
            .map(|img| img.surrogate)
            .filter(|&s| s != Surrogate::ZERO)
    }

    /// Capture every non-zero live surrogate of `target` before a truncate
    /// when `target` maintains vector or FTS indexes.
    pub(in crate::data::executor) fn kv_collection_surrogates_for_search(
        &self,
        target: KvSearchTarget<'_>,
    ) -> Vec<Surrogate> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Vec::new();
        }
        let mut surrogates: Vec<Surrogate> = self
            .kv_engine
            .export_collection(target.database_id, target.tid, target.collection)
            .into_iter()
            .map(|entry| entry.surrogate)
            .filter(|&s| s != Surrogate::ZERO)
            .collect();
        surrogates.sort_unstable();
        surrogates.dedup();
        surrogates
    }

    /// Remove one KV row's surrogate from FTS and every vector index covering
    /// `target.collection`.
    pub(in crate::data::executor) fn remove_kv_row_search(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogate: Surrogate,
        sys_to: i64,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        let KvSearchTarget {
            database_id,
            tid,
            collection,
        } = target;
        if surrogate == Surrogate::ZERO {
            return Ok(());
        }

        if self.removal_touches_text(database_id, tid, collection) {
            if let Some(log) = undo.as_deref_mut() {
                log.extend(self.capture_fts_doc_undo(
                    DatabaseId::new(database_id),
                    tid,
                    collection,
                    surrogate,
                    None,
                    None,
                )?);
            }
            let txn = self.sparse.begin_write()?;
            self.inverted.remove_document_in_txn(
                &txn,
                IndexDocScope {
                    database_id,
                    tid: TenantId::new(tid),
                    collection,
                    surrogate,
                    ordinal: sys_to,
                },
            )?;
            txn.commit().map_err(|e| crate::Error::Storage {
                engine: "inverted".into(),
                detail: format!("kv fts remove commit ({collection}): {e}"),
            })?;
        }

        let db = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);
        let prefix = format!("{collection}:");
        let mut fields: Vec<String> = self
            .vector_collections
            .keys()
            .filter_map(|(d, t, key)| {
                if *d != db || *t != tenant {
                    return None;
                }
                if key == collection {
                    Some(String::new())
                } else {
                    key.strip_prefix(&prefix).map(str::to_string)
                }
            })
            .collect();
        fields.sort_unstable();
        fields.dedup();

        let storage_key = StorageKey::for_surrogate(surrogate);
        let mut removed: Vec<VectorIndexDelta> = Vec::new();
        for field in fields {
            if let Some(delta) = self.remove_document_vector_index_field(
                database_id,
                tid,
                collection,
                &field,
                storage_key,
                sys_to,
            ) {
                removed.push(delta);
            }
        }
        removed.extend(self.end_document_multi_vectors(
            database_id,
            tid,
            collection,
            storage_key,
            sys_to,
        ));
        if !removed.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("vector", removed.len());
            if let Some(log) = undo {
                log.extend(removed.into_iter().map(VectorIndexDelta::into_delete_undo));
            }
        }
        Ok(())
    }

    /// Remove a batch of surrogates from vector and FTS indexes for
    /// `target.collection`.
    pub(in crate::data::executor) fn truncate_kv_search(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogates: &[Surrogate],
        sys_to: i64,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        for &surrogate in surrogates {
            self.remove_kv_row_search(target, surrogate, sys_to, undo.as_deref_mut())?;
        }
        Ok(())
    }

    /// Replay / committed-redo wrapper around [`Self::remove_kv_row_search`].
    pub(in crate::data::executor) fn remove_kv_row_search_replay(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogate: Surrogate,
        sys_to: i64,
        record_lsn: u64,
    ) {
        if surrogate == Surrogate::ZERO {
            return;
        }
        let recording = self.recording_redo_undo();
        let mut undo = Vec::new();
        let res =
            self.remove_kv_row_search(target, surrogate, sys_to, recording.then_some(&mut undo));
        if recording {
            self.record_redo_undo(undo);
        }
        if let Err(e) = res {
            self.handle_kv_search_replay_error(target.collection, "search_remove", record_lsn, e);
        }
    }

    /// Replay / committed-redo wrapper around [`Self::truncate_kv_search`].
    pub(in crate::data::executor) fn truncate_kv_search_replay(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogates: &[Surrogate],
        sys_to: i64,
        record_lsn: u64,
    ) {
        if surrogates.is_empty() {
            return;
        }
        let recording = self.recording_redo_undo();
        let mut undo = Vec::new();
        let res =
            self.truncate_kv_search(target, surrogates, sys_to, recording.then_some(&mut undo));
        if recording {
            self.record_redo_undo(undo);
        }
        if let Err(e) = res {
            self.handle_kv_search_replay_error(target.collection, "search_truncate", record_lsn, e);
        }
    }
}

#[cfg(test)]
#[path = "search_remove_tests.rs"]
mod tests;
