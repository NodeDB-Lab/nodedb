// SPDX-License-Identifier: BUSL-1.1

//! KV atomic operation handlers: Incr, IncrFloat, Cas, GetSet.

use nodedb_physical::physical_plan::{DeclaredColumn, KvCounterShape, KvTtlMode};
use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape};
use tracing::debug;

use super::declared_body::fit_and_admit_kv_image;
use super::search_index::KvSearchTarget;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::current_ms;
use crate::engine::kv::{AtomicError, Incremented};

/// Shared identity context for a single-key KV atomic operation
/// (INCR_FLOAT / GETSET) dispatched to this core.
pub(in crate::data::executor) struct KvAtomicCtx<'a> {
    pub(in crate::data::executor) task: &'a ExecutionTask,
    pub(in crate::data::executor) did: u64,
    pub(in crate::data::executor) tid: u64,
    pub(in crate::data::executor) collection: &'a str,
    pub(in crate::data::executor) key: &'a [u8],
    pub(in crate::data::executor) surrogate: nodedb_types::Surrogate,
    /// Compiled row-level-security WRITE predicate from the plan. Every
    /// handler reading this field decides the image it is about to persist
    /// against it.
    pub(in crate::data::executor) rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The declared columns the plan carries. The computed image re-types
    /// under them, as its WAL record and replay do.
    pub(in crate::data::executor) declared: &'a [DeclaredColumn],
}

/// The `ErrorCode` an atomic that computed or stored no value answers with.
pub(in crate::data::executor) fn atomic_error_code(
    error: AtomicError,
    collection: &str,
) -> ErrorCode {
    match error {
        AtomicError::TypeMismatch { detail } => ErrorCode::TypeMismatch {
            collection: collection.to_string(),
            detail,
        },
        AtomicError::Counter(fault) => ErrorCode::CounterFault {
            collection: collection.to_string(),
            fault,
        },
        AtomicError::Encode { detail } => ErrorCode::Internal { detail },
        // Nothing was written: the engine consults the gate before it
        // installs the computed value.
        AtomicError::Declared(error) | AtomicError::Rejected(error) => (*error).into(),
        AtomicError::Unbound(error) => error.into(),
        AtomicError::RowTooLarge(error) => error.into(),
        AtomicError::Identity(error) => error.into(),
        AtomicError::MemoryQuotaExceeded(error) => error.into(),
    }
}

/// The reply to an `INCR_FLOAT`: the new value as a number, and for a raw
/// body also the stored text. RESP answers with the text, so its reply is
/// byte for byte what `GET` returns.
pub(in crate::data::executor) fn incr_float_reply(value: f64, written: &[u8]) -> serde_json::Value {
    match std::str::from_utf8(written) {
        Ok(text) if kv_body_shape(written) == KvBodyShape::Raw => {
            serde_json::json!({ "value": value, "text": text })
        }
        _ => serde_json::json!({ "value": value }),
    }
}

/// Collection-scoped enforcement metadata captured before mutably borrowing `kv_engine`.
struct KvAtomicSpec {
    check_constraints:
        Vec<crate::data::executor::enforcement::check_constraint::CompiledCheckConstraint>,
    id_col: String,
    pk_column: Option<String>,
}

impl CoreLoop {
    /// Snapshot a KV collection's compiled `CHECK` constraints, identity
    /// column, and declared PK column before mutably borrowing `self.kv_engine`.
    fn kv_check_spec(&self, did: u64, tid: u64, collection: &str) -> KvAtomicSpec {
        let config_key = (
            crate::types::DatabaseId::new(did),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let (check_constraints, id_col) = match self.judged_doc_config(&config_key) {
            Some(config) if !config.check_constraints.is_empty() => (
                config.check_constraints.clone(),
                config
                    .declared_key
                    .clone()
                    .unwrap_or_else(|| nodedb_types::DEFAULT_IDENTITY_COLUMN.to_string()),
            ),
            _ => (
                Vec::new(),
                nodedb_types::DEFAULT_IDENTITY_COLUMN.to_string(),
            ),
        };
        KvAtomicSpec {
            check_constraints,
            id_col,
            pk_column,
        }
    }

    /// Sync search indexes, record metrics, emit the write event, and track the
    /// write on the core after a successful KV atomic mutation.
    fn finish_kv_atomic_write(
        &mut self,
        task: &ExecutionTask,
        search_target: KvSearchTarget<'_>,
        key: &[u8],
        undo: Vec<UndoEntry>,
        images: (&[u8], Option<&[u8]>),
    ) -> Result<(), Response> {
        let (written, old) = images;
        self.sync_kv_key_search_or_rollback(task, search_target, key, undo)?;
        if let Some(ref m) = self.metrics {
            m.record_kv_put();
        }
        self.emit_kv_write_event(
            task,
            search_target.collection,
            crate::event::WriteOp::Update,
            key,
            Some(written),
            old,
        );
        self.note_kv_write(
            task,
            search_target.database_id,
            search_target.tid,
            search_target.collection,
            key,
        )
        .map_err(|e| self.response_error(task, e))
    }

    fn encode_kv_atomic_reply(&self, task: &ExecutionTask, body: &serde_json::Value) -> Response {
        match response_codec::encode_json_as_msgpack(body) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }

    pub(in crate::data::executor) fn execute_kv_incr(
        &mut self,
        ctx: KvAtomicCtx<'_>,
        delta: i64,
        ttl_ms: u64,
        ttl_mode: KvTtlMode,
        shape: &KvCounterShape,
    ) -> Response {
        let KvAtomicCtx {
            task,
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
        } = ctx;
        debug!(core = self.core_id, %collection, delta, "kv incr");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        // `Incr` carries a TTL that installs a new absolute `expire_at_ms`
        // when `ttl_ms > 0` (see `atomic_put`), so the live-installed instant
        // must be the same one `wal_append_kv_op` resolved and recorded —
        // see `CoreLoop::kv_ttl_now_ms` for the precedence this resolves.
        let now_ms: u64 = self.kv_ttl_now_ms(task);
        // The engine computes the post-image and installs it in one pass, so
        // the declared column rule and the write policy are handed in and
        // applied to the computed bytes rather than to a duplicate of the
        // increment arithmetic out here.
        let crs = self.crs_context();
        let spec = self.kv_check_spec(did, tid, collection);
        let admit = |image: &[u8]| {
            fit_and_admit_kv_image(
                image,
                declared,
                rls_write_check,
                &spec.check_constraints,
                &spec.id_col,
                key,
                tid,
                collection,
                &crs,
            )
        };
        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        match self.kv_engine.incr_step(
            crate::engine::kv::AtomicKeyCtx {
                database_id: did,
                tenant_id: tid,
                collection,
                key,
                now_ms,
                surrogate,
            },
            crate::engine::kv::IncrStep {
                delta,
                ttl_ms,
                ttl_mode,
                shape,
            },
            &admit,
            spec.pk_column.as_deref(),
        ) {
            Ok(Incremented { value, written }) => {
                // The event carries the bytes the engine stored: the whole row
                // for a typed row, the decimal text for a raw body.
                if let Err(resp) =
                    self.finish_kv_atomic_write(task, search_target, key, undo, (&written, None))
                {
                    return resp;
                }
                self.encode_kv_atomic_reply(task, &serde_json::json!({ "value": value }))
            }
            Err(error) => self.response_atomic_error(task, collection, error),
        }
    }

    pub(in crate::data::executor) fn execute_kv_incr_float(
        &mut self,
        ctx: KvAtomicCtx<'_>,
        delta: &str,
        shape: &KvCounterShape,
    ) -> Response {
        let KvAtomicCtx {
            task,
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
        } = ctx;
        debug!(core = self.core_id, %collection, %delta, "kv incr_float");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        let now_ms: u64 = self.epoch_system_ms.map_or_else(current_ms, |ms| ms as u64);
        // Same engine-internal compute-and-persist as `Incr` — see there.
        let crs = self.crs_context();
        let spec = self.kv_check_spec(did, tid, collection);
        let admit = |image: &[u8]| {
            fit_and_admit_kv_image(
                image,
                declared,
                rls_write_check,
                &spec.check_constraints,
                &spec.id_col,
                key,
                tid,
                collection,
                &crs,
            )
        };
        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        match self.kv_engine.incr_float(
            crate::engine::kv::AtomicKeyCtx {
                database_id: did,
                tenant_id: tid,
                collection,
                key,
                now_ms,
                surrogate,
            },
            delta,
            shape,
            &admit,
            spec.pk_column.as_deref(),
        ) {
            Ok(Incremented { value, written }) => {
                // The event carries the bytes the engine stored: the whole row
                // for a typed row, the decimal text for a raw body.
                if let Err(resp) =
                    self.finish_kv_atomic_write(task, search_target, key, undo, (&written, None))
                {
                    return resp;
                }
                self.encode_kv_atomic_reply(task, &incr_float_reply(value, &written))
            }
            Err(error) => self.response_atomic_error(task, collection, error),
        }
    }

    pub(in crate::data::executor) fn execute_kv_cas(
        &mut self,
        ctx: KvAtomicCtx<'_>,
        expected: &[u8],
        new_value: &[u8],
    ) -> Response {
        let KvAtomicCtx {
            task,
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
        } = ctx;
        debug!(core = self.core_id, %collection, "kv cas");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        let now_ms: u64 = self.epoch_system_ms.map_or_else(current_ms, |ms| ms as u64);
        // A swap into a typed row stores the row with one column replaced, not
        // `new_value` itself, so the declared rule and the policy apply to the
        // image the engine computes — see `Incr`.
        let crs = self.crs_context();
        let spec = self.kv_check_spec(did, tid, collection);
        let admit = |image: &[u8]| {
            fit_and_admit_kv_image(
                image,
                declared,
                rls_write_check,
                &spec.check_constraints,
                &spec.id_col,
                key,
                tid,
                collection,
                &crs,
            )
        };
        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        let result = match self.kv_engine.cas(
            crate::engine::kv::AtomicKeyCtx {
                database_id: did,
                tenant_id: tid,
                collection,
                key,
                now_ms,
                surrogate,
            },
            expected,
            new_value,
            &admit,
            spec.pk_column.as_deref(),
        ) {
            Ok(result) => result,
            Err(error) => return self.response_atomic_error(task, collection, error),
        };

        if let Some(written) = &result.written
            && let Err(resp) =
                self.finish_kv_atomic_write(task, search_target, key, undo, (written, None))
        {
            return resp;
        }

        let current_b64 = result
            .current_value
            .as_ref()
            .map(|v| base64::Engine::encode(&base64::engine::general_purpose::STANDARD, v));
        self.encode_kv_atomic_reply(
            task,
            &serde_json::json!({
                "success": result.success(),
                "current_value": current_b64,
            }),
        )
    }

    /// `rls_filters` decides the OLD value handed back: `GETSET` is a read as
    /// much as a write, so a row the read policy hides must come back absent
    /// rather than being disclosed by the write that replaced it. The write
    /// half is a separate decision on the image the write stores.
    pub(in crate::data::executor) fn execute_kv_getset(
        &mut self,
        ctx: KvAtomicCtx<'_>,
        new_value: &[u8],
        rls_filters: &[u8],
    ) -> Response {
        let KvAtomicCtx {
            task,
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
        } = ctx;
        debug!(core = self.core_id, %collection, "kv getset");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        let now_ms: u64 = self.epoch_system_ms.map_or_else(current_ms, |ms| ms as u64);
        // A write into a typed row stores the row with one column replaced, so
        // the declared rule and the policy apply to the image the engine
        // computes — see `Incr`.
        let crs = self.crs_context();
        let spec = self.kv_check_spec(did, tid, collection);
        let admit = |image: &[u8]| {
            fit_and_admit_kv_image(
                image,
                declared,
                rls_write_check,
                &spec.check_constraints,
                &spec.id_col,
                key,
                tid,
                collection,
                &crs,
            )
        };
        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        let crate::engine::kv::GetSetResult { old, written } = match self.kv_engine.getset(
            crate::engine::kv::AtomicKeyCtx {
                database_id: did,
                tenant_id: tid,
                collection,
                key,
                now_ms,
                surrogate,
            },
            new_value,
            &admit,
            spec.pk_column.as_deref(),
        ) {
            Ok(result) => result,
            Err(error) => return self.response_atomic_error(task, collection, error),
        };

        if let Err(resp) =
            self.finish_kv_atomic_write(task, search_target, key, undo, (&written, old.as_deref()))
        {
            return resp;
        }

        // A row the read policy excludes is reported exactly as an absent row,
        // the same convention `execute_kv_get` uses — the caller cannot tell it
        // apart from a key that never existed, so the reply discloses nothing.
        // A filter that fails to evaluate withholds the value too: an old value
        // the policy could not be decided against is not one it cleared.
        let disclosable_old = match &old {
            Some(bytes) => match self.row_passes_rls(bytes, rls_filters) {
                Ok(true) => old.as_deref(),
                Ok(false) => None,
                Err(e) => {
                    return self.response_error(task, ErrorCode::from(e));
                }
            },
            None => None,
        };

        let old_b64 = disclosable_old
            .map(|v| base64::Engine::encode(&base64::engine::general_purpose::STANDARD, v));
        self.encode_kv_atomic_reply(task, &serde_json::json!({ "old_value": old_b64 }))
    }

    /// The error response for an atomic that computed or stored no value.
    pub(in crate::data::executor) fn response_atomic_error(
        &self,
        task: &ExecutionTask,
        collection: &str,
        error: AtomicError,
    ) -> Response {
        self.response_error(task, atomic_error_code(error, collection))
    }
}

#[cfg(test)]
#[path = "atomic_tests.rs"]
mod tests;
