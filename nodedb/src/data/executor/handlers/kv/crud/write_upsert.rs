// SPDX-License-Identifier: BUSL-1.1

//! `INSERT ... ON CONFLICT (key) DO UPDATE SET ...` read-modify-write handler.

use tracing::debug;

use super::super::search_index::KvSearchTarget;
use super::types::KvInsertOnConflictUpdateParams;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// SQL `INSERT ... ON CONFLICT (key) DO UPDATE SET ...` semantics.
    /// Read-modify-write: if the key is absent, plain put; if present,
    /// merge through `merge_kv_conflict_body` (with `EXCLUDED` resolving
    /// to the would-be-inserted row) and write the result back in the
    /// stored body's shape.
    pub(in crate::data::executor) fn execute_kv_insert_on_conflict_update(
        &mut self,
        task: &ExecutionTask,
        params: KvInsertOnConflictUpdateParams<'_>,
    ) -> Response {
        let KvInsertOnConflictUpdateParams {
            did,
            tid,
            collection,
            key,
            value,
            ttl_ms,
            zero_ttl,
            updates,
            surrogate,
            rls_write_check,
            returning,
            rls_filters,
            declared,
        } = params;
        debug!(core = self.core_id, %collection, "kv insert-on-conflict-update");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        // See `CoreLoop::kv_ttl_now_ms` for the precedence this resolves.
        let now_ms = self.kv_ttl_now_ms(task);
        let existing_bytes = self.kv_engine.get(did, tid, collection, key, now_ms);

        // If a live row already exists at `key`, the write policy must also
        // admit that replaced row before an upsert/merge can claim it.
        if let Some(existing) = existing_bytes.as_deref()
            && let Err(e) =
                self.admit_kv_image(rls_write_check, existing, key, did, tid, collection)
        {
            return self.response_error(task, e);
        }

        let stored_bytes: Vec<u8> = match super::super::conflict_merge::merge_kv_conflict_body(
            existing_bytes.as_deref(),
            value,
            updates,
            declared,
            &self.crs_context(),
        ) {
            Ok(b) => b,
            Err(e) => return self.response_error(task, e),
        };

        // `stored_bytes` is whichever body this op actually persists — the
        // incoming row when the key was absent, the merge when it was present.
        // Deciding the merge is the point: admitting only the incoming row
        // would clear a write whose real post-image the policy never saw.
        if let Err(e) =
            self.admit_kv_image(rls_write_check, &stored_bytes, key, did, tid, collection)
        {
            return self.response_error(task, e);
        }
        if let Err(e) = self.check_kv_constraints(did, tid, collection, &stored_bytes, key) {
            return self.response_error(task, e);
        }
        if let Err(e) = collection_vshard(crate::types::DatabaseId::new(did), collection) {
            return self.response_error(task, e);
        }

        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        let expiry_rule = crate::engine::kv::KvWriteExpiry::from_op_ttl(ttl_ms, zero_ttl);
        if let Err(e) = self.kv_engine.put_with_expiry(
            crate::engine::kv::KvPutParams {
                database_id: did,
                tenant_id: tid,
                collection,
                key,
                value: &stored_bytes,
                ttl_ms,
                now_ms,
                surrogate,
            },
            expiry_rule,
        ) {
            return self.response_error(task, e);
        }
        if let Err(response) = self.sync_kv_key_search_or_rollback(task, search_target, key, undo) {
            return response;
        }
        if let Some(ref m) = self.metrics {
            m.record_kv_put();
        }
        if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
            return self.response_error(task, e);
        }

        // `ON CONFLICT DO UPDATE` onto an existing row is an Update from
        // every downstream consumer's perspective; a fresh key with no
        // prior value is an Insert. The pre-write `existing_bytes` probe
        // above is the source of truth.
        let (op, old_slice): (_, Option<&[u8]>) = match existing_bytes.as_deref() {
            Some(o) => (crate::event::WriteOp::Update, Some(o)),
            None => (crate::event::WriteOp::Insert, None),
        };
        self.emit_kv_write_event(task, collection, op, key, Some(&stored_bytes), old_slice);

        if let Some(spec) = returning {
            // The MERGED body, not the caller's: on a conflict the submitted
            // values are only part of what the row now holds, so echoing them
            // would report a row that does not exist. `stored_bytes` is the
            // exact body the put above persisted — the same bytes the write
            // gate was decided against.
            return self.kv_stored_returning_response(
                task,
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &[(key, stored_bytes.as_slice())],
            );
        }
        let op_str = if existing_bytes.is_some() {
            "update"
        } else {
            "insert"
        };
        self.response_affected_with_op(task, 1, op_str)
    }
}
