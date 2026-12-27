// SPDX-License-Identifier: BUSL-1.1

//! KV `DELETE` and `TRUNCATE` handlers.

use tracing::debug;

use super::super::search_index::KvSearchTarget;
use super::types::KvDeleteParams;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::handlers::returning_rows::KvStoredRow;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// `rls_write_check` is the compiled RLS write policy. The row a delete
    /// removes is the image the policy decides, and one rejected key fails
    /// the whole statement before any key is removed. Every removed row's
    /// pre-image is read: the policy decides it, `RETURNING` projects it, and
    /// the delete event carries it as the OLD row.
    pub(in crate::data::executor) fn execute_kv_delete(
        &mut self,
        task: &ExecutionTask,
        params: KvDeleteParams<'_>,
    ) -> Response {
        let KvDeleteParams {
            did,
            tid,
            collection,
            keys,
            rls_write_check,
            returning,
            rls_filters,
        } = params;
        debug!(core = self.core_id, %collection, count = keys.len(), "kv delete");
        let now_ms = self.kv_ttl_now_ms(task);

        let gated = !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        );
        // Pre-images of the keys that exist, in `keys` order: the rows the
        // write gate decides, the rows `RETURNING` projects, and the OLD rows
        // the delete events carry. An absent key removes no row, so it has no
        // image, counts as not-deleted, and emits no event. A key named twice
        // removes one row.
        let mut pre_images: Vec<(&[u8], Vec<u8>)> = Vec::with_capacity(keys.len());
        let mut seen: std::collections::HashSet<&[u8]> =
            std::collections::HashSet::with_capacity(keys.len());
        for key in keys {
            if !seen.insert(key.as_slice()) {
                continue;
            }
            let Some(body) = self.kv_engine.get(did, tid, collection, key, now_ms) else {
                continue;
            };
            if gated
                && let Err(e) =
                    self.admit_kv_image(rls_write_check, &body, key, did, tid, collection)
            {
                return self.response_error(task, e);
            }
            pre_images.push((key.as_slice(), body));
        }

        // Each removed key is noted under the collection's vShard. A name with
        // no vShard is refused before any key is removed.
        if let Err(e) = collection_vshard(crate::types::DatabaseId::new(did), collection) {
            return self.response_error(task, e);
        }

        let search_target = KvSearchTarget::new(did, tid, collection);
        let search_surrogates: Vec<_> = if self.kv_needs_search_index(did, tid, collection) {
            seen.iter()
                .filter_map(|key| self.kv_key_surrogate_for_search(search_target, key))
                .collect()
        } else {
            Vec::new()
        };
        let mut undo = if !search_surrogates.is_empty() {
            seen.iter()
                .filter_map(|key| self.kv_delete_search_undo(search_target, key))
                .collect()
        } else {
            Vec::new()
        };

        let count = self.kv_engine.delete(did, tid, collection, keys, now_ms);
        if !search_surrogates.is_empty() {
            let sys_to = self.bitemporal_ordinal();
            if let Err(e) =
                self.truncate_kv_search(search_target, &search_surrogates, sys_to, Some(&mut undo))
            {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }
        if let Some(ref m) = self.metrics {
            m.record_kv_delete();
        }
        if count > 0 {
            for key in keys {
                if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
                    return self.response_error(task, e);
                }
            }
        }

        // One delete event per removed row, carrying the row it removed.
        for (key, body) in &pre_images {
            self.emit_kv_write_event(
                task,
                collection,
                crate::event::WriteOp::Delete,
                key,
                None,
                Some(body.as_slice()),
            );
        }

        if let Some(spec) = returning {
            // The pre-images ARE the removed rows: the core loop runs ops
            // serially, so nothing slips between the read and the delete. A
            // delete that matched no key ships an EMPTY row set, never a
            // count, so the RETURNING renderer decodes the shape it asked for.
            let rows: Vec<KvStoredRow<'_>> = pre_images
                .iter()
                .map(|(key, body)| (*key, body.as_slice()))
                .collect();
            return self.kv_stored_returning_response(
                task,
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &rows,
            );
        }

        match response_codec::encode_count("deleted", count) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }

    pub(in crate::data::executor) fn execute_kv_truncate(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        collection: &str,
    ) -> Response {
        debug!(core = self.core_id, %collection, "kv truncate");
        let search_target = KvSearchTarget::new(did, tid, collection);
        let search_surrogates = self.kv_collection_surrogates_for_search(search_target);
        let mut undo = if !search_surrogates.is_empty() {
            vec![
                crate::data::executor::handlers::transaction::undo::UndoEntry::KvTruncate {
                    collection: collection.to_string(),
                    rows: self.kv_engine.export_collection(did, tid, collection),
                },
            ]
        } else {
            Vec::new()
        };
        let count = self.kv_engine.truncate(did, tid, collection);
        if !search_surrogates.is_empty() {
            let sys_to = self.bitemporal_ordinal();
            if let Err(e) =
                self.truncate_kv_search(search_target, &search_surrogates, sys_to, Some(&mut undo))
            {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }
        // Every key leaves, and no per-key version names them.
        if let Err(e) = self.note_task_collection_wipe(task, tid, collection) {
            return self.response_error(task, e);
        }
        match response_codec::encode_count("deleted", count) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}
