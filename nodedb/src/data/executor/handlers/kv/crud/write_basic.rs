// SPDX-License-Identifier: BUSL-1.1

//! KV point-write handlers: UPSERT-style `PUT`, SQL `INSERT` (unique
//! violation on duplicate), and `INSERT ... ON CONFLICT DO NOTHING`.

use tracing::debug;

use super::super::rls::admit_kv_row;
use super::super::search_index::KvSearchTarget;
use super::types::KvWriteParams;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// The refusal of a SQL `INSERT` whose key is already stored, or repeated
/// earlier in the same statement: `unique_violation` (SQLSTATE 23505).
pub(in crate::data::executor) fn kv_duplicate_key(collection: &str, key: &[u8]) -> crate::Error {
    let key_str = String::from_utf8_lossy(key);
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "unique".to_string(),
        detail: format!(
            "duplicate key value '{key_str}' violates primary-key uniqueness on '{collection}'"
        ),
    }
}

impl CoreLoop {
    /// Apply the pre-note KV PUT mutation (budget check, engine write, metrics,
    /// and write event) without advancing write bookkeeping.
    pub(super) fn apply_kv_put_mutation(
        &mut self,
        task: &ExecutionTask,
        params: &KvWriteParams<'_>,
    ) -> Result<(), Response> {
        if self.kv_engine.is_over_budget() {
            return Err(self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            ));
        }

        // See `CoreLoop::kv_ttl_now_ms` for the precedence this resolves.
        let now_ms: u64 = self.kv_ttl_now_ms(task);
        if let Err(e) = admit_kv_row(
            params.rls_write_check,
            params.value,
            params.key,
            params.tid,
            params.collection,
            &self.crs_context(),
        ) {
            return Err(self.response_error(task, e));
        }
        if !matches!(
            params.rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) && let Some(existing) = self.kv_engine.get(
            params.did,
            params.tid,
            params.collection,
            params.key,
            now_ms,
        ) && let Err(e) = admit_kv_row(
            params.rls_write_check,
            &existing,
            params.key,
            params.tid,
            params.collection,
            &self.crs_context(),
        ) {
            return Err(self.response_error(task, e));
        }

        if let Err(e) = self.check_kv_constraints(
            params.did,
            params.tid,
            params.collection,
            params.value,
            params.key,
        ) {
            return Err(self.response_error(task, e));
        }

        let search_target = KvSearchTarget::new(params.did, params.tid, params.collection);
        let undo = self.begin_kv_search_undo(search_target, params.key);
        let old = match self.kv_engine.put(crate::engine::kv::KvPutParams {
            database_id: params.did,
            tenant_id: params.tid,
            collection: params.collection,
            key: params.key,
            value: params.value,
            ttl_ms: params.ttl_ms,
            now_ms,
            surrogate: params.surrogate,
        }) {
            Ok(old) => old,
            Err(e) => return Err(self.response_error(task, e)),
        };
        self.sync_kv_key_search_or_rollback(task, search_target, params.key, undo)?;
        if let Some(ref m) = self.metrics {
            m.record_kv_put();
        }

        // RESP SET / UPSERT semantics: if `old` is present the write
        // replaced an existing row and the Event Plane must see an Update
        // event with both sides populated. Otherwise it was a fresh
        // Insert.
        let (op, old_slice): (_, Option<&[u8]>) = match old.as_deref() {
            Some(o) => (crate::event::WriteOp::Update, Some(o)),
            None => (crate::event::WriteOp::Insert, None),
        };
        self.emit_kv_write_event(
            task,
            params.collection,
            op,
            params.key,
            Some(params.value),
            old_slice,
        );
        Ok(())
    }

    pub(in crate::data::executor) fn execute_kv_put(
        &mut self,
        task: &ExecutionTask,
        params: KvWriteParams<'_>,
    ) -> Response {
        debug!(
            core = self.core_id,
            collection = params.collection,
            "kv put"
        );

        if let Err(response) = self.apply_kv_put_mutation(task, &params) {
            return response;
        }

        if let Err(e) =
            self.note_kv_write(task, params.did, params.tid, params.collection, params.key)
        {
            return self.response_error(task, e);
        }
        if let Some(spec) = params.returning {
            // `value` IS the stored body on this path: the put writes the
            // caller's bytes verbatim, so projecting them is projecting the
            // stored post-image, not an echo of the request.
            return self.kv_stored_returning_response(
                task,
                params.did,
                params.tid,
                params.collection,
                spec,
                params.rls_filters,
                &[(params.key, params.value)],
            );
        }
        self.response_affected(task, 1)
    }

    /// SQL `INSERT` semantics: write only if key doesn't already exist.
    /// Duplicate raises `unique_violation` (SQLSTATE 23505). Distinct from
    /// `execute_kv_put` which is RESP-SET / UPSERT upsert semantics.
    ///
    /// Existence probe is linearizable with the subsequent put: KV shards
    /// are pinned to one Data Plane core (vshard routing), and the core
    /// loop runs ops serially — no other writer can slip between the
    /// probe and the put on the same key.
    pub(in crate::data::executor) fn execute_kv_insert(
        &mut self,
        task: &ExecutionTask,
        params: KvWriteParams<'_>,
    ) -> Response {
        let KvWriteParams {
            did,
            tid,
            collection,
            key,
            value,
            ttl_ms,
            surrogate,
            returning,
            rls_filters,
            rls_write_check,
        } = params;
        debug!(core = self.core_id, %collection, "kv insert");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        if let Err(e) = admit_kv_row(
            rls_write_check,
            value,
            key,
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, e);
        }

        // See `CoreLoop::kv_ttl_now_ms` for the precedence this resolves.
        let now_ms = self.kv_ttl_now_ms(task);
        if self
            .kv_engine
            .get(did, tid, collection, key, now_ms)
            .is_some()
        {
            return self.response_error(task, kv_duplicate_key(collection, key));
        }

        if let Err(e) = self.check_kv_constraints(did, tid, collection, value, key) {
            return self.response_error(task, e);
        }

        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        if let Err(e) = self.kv_engine.put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection,
            key,
            value,
            ttl_ms,
            now_ms,
            surrogate,
        }) {
            return self.response_error(task, e);
        }
        if let Err(response) = self.sync_kv_key_search_or_rollback(task, search_target, key, undo) {
            return response;
        }
        if let Some(ref m) = self.metrics {
            m.record_kv_put();
        }

        self.emit_kv_write_event(
            task,
            collection,
            crate::event::WriteOp::Insert,
            key,
            Some(value),
            None,
        );

        if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
            return self.response_error(task, e);
        }
        if let Some(spec) = returning {
            return self.kv_stored_returning_response(
                task,
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &[(key, value)],
            );
        }
        self.response_affected(task, 1)
    }

    /// SQL `INSERT ... ON CONFLICT DO NOTHING` semantics: write if absent,
    /// silent no-op on duplicate. No error on conflict.
    pub(in crate::data::executor) fn execute_kv_insert_if_absent(
        &mut self,
        task: &ExecutionTask,
        params: KvWriteParams<'_>,
    ) -> Response {
        let KvWriteParams {
            did,
            tid,
            collection,
            key,
            value,
            ttl_ms,
            surrogate,
            returning,
            rls_filters,
            rls_write_check,
        } = params;
        debug!(core = self.core_id, %collection, "kv insert-if-absent");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        if let Err(e) = admit_kv_row(
            rls_write_check,
            value,
            key,
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, e);
        }

        // See `CoreLoop::kv_ttl_now_ms` for the precedence this resolves.
        let now_ms = self.kv_ttl_now_ms(task);
        if self
            .kv_engine
            .get(did, tid, collection, key, now_ms)
            .is_some()
        {
            // Key already present: `ON CONFLICT DO NOTHING` inserts nothing, so
            // it reports 0 rows — matches the strict/schemaless `if_absent`
            // path, which reports 0 for the same reason.
            //
            // A `RETURNING` on the same statement ships an EMPTY row set rather
            // than the count shape: nothing was written, so there is no
            // post-image to project, and a count payload would be decoded as a
            // row set of the wrong shape by the RETURNING renderer.
            if let Some(spec) = returning {
                return self.kv_stored_returning_response(
                    task,
                    did,
                    tid,
                    collection,
                    spec,
                    rls_filters,
                    &[],
                );
            }
            return self.response_affected(task, 0);
        }

        if let Err(e) = self.check_kv_constraints(did, tid, collection, value, key) {
            return self.response_error(task, e);
        }

        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        if let Err(e) = self.kv_engine.put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection,
            key,
            value,
            ttl_ms,
            now_ms,
            surrogate,
        }) {
            return self.response_error(task, e);
        }
        if let Err(response) = self.sync_kv_key_search_or_rollback(task, search_target, key, undo) {
            return response;
        }
        if let Some(ref m) = self.metrics {
            m.record_kv_put();
        }

        self.emit_kv_write_event(
            task,
            collection,
            crate::event::WriteOp::Insert,
            key,
            Some(value),
            None,
        );

        if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
            return self.response_error(task, e);
        }
        if let Some(spec) = returning {
            return self.kv_stored_returning_response(
                task,
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &[(key, value)],
            );
        }
        self.response_affected(task, 1)
    }

    /// Record a committed KV point write's version, keyed by the raw KV key
    /// bytes, if a WAL LSN was threaded onto the task. Shared by every KV write
    /// chokepoint (basic put/delete, atomic ops, batch, field, TTL).
    pub(in crate::data::executor) fn note_kv_write(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        collection: &str,
        key: &[u8],
    ) -> crate::Result<()> {
        let Some(stamp) = self.task_write_stamp(task) else {
            return Ok(());
        };
        self.note_write(
            crate::types::DatabaseId::new(did),
            crate::types::TenantId::new(tid),
            collection,
            Some(crate::data::executor::core_loop::write_note::KeyRepr::KvKey(Box::from(key))),
            stamp,
        )
    }
}

#[cfg(test)]
#[path = "write_basic_tests.rs"]
mod tests;
