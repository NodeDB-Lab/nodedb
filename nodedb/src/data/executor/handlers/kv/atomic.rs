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
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{DeclaredColumn, KvCounterShape, KvOp, KvTtlMode};
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, Value};

    use super::KvAtomicCtx;
    use crate::bridge::envelope::{PhysicalPlan, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::task::ExecutionTask;
    use crate::event::WriteOp;
    use crate::event::bus::{EventConsumerRx, create_event_bus_with_capacity};
    use crate::types::{DatabaseId, TenantId, VShardId};

    const TID: u64 = 1;
    const COLLECTION: &str = "kv_counters";

    struct CoreHarness {
        core: CoreLoop,
        events: EventConsumerRx,
        _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
        _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    /// A core whose write events land on `events`.
    fn make_core() -> CoreHarness {
        use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
        use nodedb_bridge::buffer::RingBuffer;

        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let mut core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("open core");
        let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
        core.set_event_producer(producers.pop().expect("producer"));
        CoreHarness {
            core,
            events: consumers.pop().expect("consumer"),
            _req_tx: req_tx,
            _resp_rx: resp_rx,
            _dir: dir,
        }
    }

    fn did() -> u64 {
        DatabaseId::DEFAULT.as_u64()
    }

    fn task() -> ExecutionTask {
        CoreLoop::replay_task(
            TenantId::new(TID),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            PhysicalPlan::Kv(KvOp::Get {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"seed".to_vec(),
                rls_filters: Vec::new(),
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            None,
        )
    }

    fn seed(core: &mut CoreLoop, key: &[u8], value: &[u8]) {
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection: COLLECTION,
                key,
                value,
                ttl_ms: 0,
                now_ms: crate::engine::kv::current_ms(),
                surrogate: Surrogate::new(1),
            })
            .expect("a bound row writes");
    }

    fn stored(core: &CoreLoop, key: &[u8]) -> Vec<u8> {
        core.kv_engine
            .get(did(), TID, COLLECTION, key, crate::engine::kv::current_ms())
            .expect("the key holds a value")
    }

    fn typed_row(fields: &[(&str, Value)]) -> Vec<u8> {
        let map: HashMap<String, Value> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode row")
    }

    /// The `{key, value}` row a KV write event carries for `stored`.
    fn kv_row(key: &str, stored: &[u8]) -> Vec<u8> {
        nodedb_query::msgpack_scan::kv_row_msgpack(key, stored).expect("row")
    }

    fn columns(bytes: &[u8]) -> HashMap<String, Value> {
        match nodedb_types::value_from_msgpack(bytes).expect("decode row") {
            Value::Object(map) => map,
            other => panic!("expected a typed row, got {other:?}"),
        }
    }

    fn ctx<'a>(
        task: &'a ExecutionTask,
        key: &'a [u8],
        check: &'a RlsWriteCheck,
    ) -> KvAtomicCtx<'a> {
        ctx_declared(task, key, check, &[])
    }

    /// [`ctx`] for a plan that carries `declared`.
    fn ctx_declared<'a>(
        task: &'a ExecutionTask,
        key: &'a [u8],
        check: &'a RlsWriteCheck,
        declared: &'a [DeclaredColumn],
    ) -> KvAtomicCtx<'a> {
        KvAtomicCtx {
            task,
            did: did(),
            tid: TID,
            collection: COLLECTION,
            key,
            surrogate: Surrogate::new(1),
            rls_write_check: check,
            declared,
        }
    }

    #[test]
    fn incr_on_a_typed_row_emits_the_whole_stored_row() {
        let mut h = make_core();
        seed(
            &mut h.core,
            b"player",
            &typed_row(&[
                ("label", Value::String("gold".into())),
                ("n", Value::Integer(5)),
            ]),
        );

        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let resp = h.core.execute_kv_incr(
            ctx(&t, b"player", &check),
            3,
            0,
            KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let event = h.events.try_recv().expect("INCR emits a write event");
        assert_eq!(event.op, WriteOp::Update);
        let new_value = event.new_value.expect("the event carries the new row");
        assert_eq!(
            new_value.as_ref(),
            kv_row("player", &stored(&h.core, b"player")).as_slice(),
            "the event carries the stored row, shaped as the KV read row"
        );
        let row = columns(&new_value);
        assert_eq!(row.get("key"), Some(&Value::String("player".into())));
        assert_eq!(row.get("n"), Some(&Value::Integer(8)));
        assert_eq!(row.get("label"), Some(&Value::String("gold".into())));
    }

    #[test]
    fn incr_float_on_a_typed_row_emits_the_whole_stored_row() {
        let mut h = make_core();
        seed(
            &mut h.core,
            b"player",
            &typed_row(&[
                ("label", Value::String("gold".into())),
                ("score", Value::Float(1.5)),
            ]),
        );

        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let resp =
            h.core
                .execute_kv_incr_float(ctx(&t, b"player", &check), "1", &KvCounterShape::Raw);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let event = h.events.try_recv().expect("INCR_FLOAT emits a write event");
        let new_value = event.new_value.expect("the event carries the new row");
        assert_eq!(
            new_value.as_ref(),
            kv_row("player", &stored(&h.core, b"player")).as_slice()
        );
        let row = columns(&new_value);
        assert_eq!(row.get("score"), Some(&Value::Float(2.5)));
        assert_eq!(row.get("label"), Some(&Value::String("gold".into())));
    }

    #[test]
    fn incr_on_a_raw_body_emits_the_stored_decimal_text() {
        let mut h = make_core();
        seed(&mut h.core, b"hits", b"41");

        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let resp = h.core.execute_kv_incr(
            ctx(&t, b"hits", &check),
            1,
            0,
            KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let event = h.events.try_recv().expect("INCR emits a write event");
        assert_eq!(
            event.new_value.as_deref(),
            Some(kv_row("hits", b"42").as_slice())
        );
        let row = columns(event.new_value.as_deref().expect("the new row"));
        assert_eq!(row.get("value"), Some(&Value::String("42".into())));
        assert_eq!(stored(&h.core, b"hits"), b"42".to_vec());
    }

    /// The declared numeric columns a plan carries for `declared`.
    fn declare(declared: &[(&str, &str)]) -> Vec<DeclaredColumn> {
        declared
            .iter()
            .map(|(name, declared)| {
                DeclaredColumn::from_declared(name, declared).expect("numeric declaration")
            })
            .collect()
    }

    fn is_out_of_range(resp: &crate::bridge::envelope::Response) -> bool {
        matches!(
            resp.error_code.as_deref(),
            Some(crate::bridge::envelope::ErrorCode::NumericValueOutOfRange { .. })
        )
    }

    #[test]
    fn incr_past_a_declared_smallint_is_refused_and_writes_nothing() {
        let mut h = make_core();
        let row = typed_row(&[
            ("label", Value::String("gold".into())),
            ("n", Value::Integer(32767)),
        ]);
        seed(&mut h.core, b"player", &row);
        let cols = declare(&[("n", "SMALLINT")]);

        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let resp = h.core.execute_kv_incr(
            ctx_declared(&t, b"player", &check, &cols),
            1,
            0,
            KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
        assert!(
            h.events.try_recv().is_none(),
            "a refused INCR emits no event"
        );
        assert_eq!(stored(&h.core, b"player"), row);

        let resp = h.core.execute_kv_incr(
            ctx_declared(&t, b"player", &check, &cols),
            -1,
            0,
            KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(
            columns(&stored(&h.core, b"player")).get("n"),
            Some(&Value::Integer(32766))
        );
    }

    #[test]
    fn incr_float_meets_a_declared_decimal() {
        let mut h = make_core();
        let cols = declare(&[("value", "DECIMAL(5,2)")]);
        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();

        seed(&mut h.core, b"price", b"999.99");
        let resp = h.core.execute_kv_incr_float(
            ctx_declared(&t, b"price", &check, &cols),
            "1",
            &KvCounterShape::Raw,
        );
        assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, b"price"), b"999.99".to_vec());

        seed(&mut h.core, b"fee", b"1.50");
        let resp = h.core.execute_kv_incr_float(
            ctx_declared(&t, b"fee", &check, &cols),
            "0.005",
            &KvCounterShape::Raw,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(
            stored(&h.core, b"fee"),
            b"1.51".to_vec(),
            "the stored value is rounded to the declared scale"
        );
        let reply: serde_json::Value =
            nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("decode reply");
        assert_eq!(reply["value"], serde_json::json!(1.51));
        assert_eq!(reply["text"], serde_json::json!("1.51"));
    }

    #[test]
    fn cas_and_getset_past_a_declared_smallint_are_refused() {
        let mut h = make_core();
        let cols = declare(&[("value", "SMALLINT")]);
        seed(&mut h.core, b"slot", b"5");
        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();

        let resp = h
            .core
            .execute_kv_cas(ctx_declared(&t, b"slot", &check, &cols), b"5", b"40000");
        assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, b"slot"), b"5".to_vec());

        let resp =
            h.core
                .execute_kv_getset(ctx_declared(&t, b"slot", &check, &cols), b"40000", &[]);
        assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, b"slot"), b"5".to_vec());
        assert!(
            h.events.try_recv().is_none(),
            "a refused write emits no event"
        );

        let resp = h
            .core
            .execute_kv_getset(ctx_declared(&t, b"slot", &check, &cols), b"7", &[]);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, b"slot"), b"7".to_vec());
    }

    #[test]
    fn incr_on_raw_text_that_is_not_an_integer_answers_the_counter_fault() {
        let mut h = make_core();
        seed(&mut h.core, b"name", b"abc");

        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let resp = h.core.execute_kv_incr(
            ctx(&t, b"name", &check),
            1,
            0,
            KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert_eq!(resp.status, Status::Error);
        assert_eq!(
            resp.error_code.map(|code| *code),
            Some(crate::bridge::envelope::ErrorCode::CounterFault {
                collection: COLLECTION.into(),
                fault: crate::bridge::envelope::CounterFault::NotAnInteger,
            })
        );
        assert!(
            h.events.try_recv().is_none(),
            "a refused INCR emits no event"
        );
        assert_eq!(stored(&h.core, b"name"), b"abc".to_vec());
    }

    #[test]
    fn a_put_emits_the_key_value_row_as_its_new_image() {
        let mut h = make_core();
        let t = task();
        let resp = h.core.execute_kv_put(
            &t,
            crate::data::executor::handlers::kv::crud::KvWriteParams {
                did: did(),
                tid: TID,
                collection: COLLECTION,
                key: b"k",
                value: b"x",
                ttl_ms: 0,
                surrogate: Surrogate::new(1),
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let event = h.events.try_recv().expect("a put emits a write event");
        assert_eq!(event.op, WriteOp::Insert);
        let row = columns(event.new_value.as_deref().expect("the new row"));
        assert_eq!(row.get("key"), Some(&Value::String("k".into())));
        assert_eq!(row.get("value"), Some(&Value::String("x".into())));
        assert!(event.old_value.is_none(), "a fresh key has no old row");
    }

    #[test]
    fn a_delete_emits_the_removed_row_as_its_old_image() {
        let mut h = make_core();
        seed(&mut h.core, b"k", b"x");
        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let keys = vec![b"k".to_vec(), b"absent".to_vec()];
        let resp = h.core.execute_kv_delete(
            &t,
            crate::data::executor::handlers::kv::crud::KvDeleteParams {
                did: did(),
                tid: TID,
                collection: COLLECTION,
                keys: &keys,
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let event = h.events.try_recv().expect("a delete emits a write event");
        assert_eq!(event.op, WriteOp::Delete);
        assert!(event.new_value.is_none());
        let row = columns(event.old_value.as_deref().expect("the removed row"));
        assert_eq!(row.get("key"), Some(&Value::String("k".into())));
        assert_eq!(row.get("value"), Some(&Value::String("x".into())));
        assert!(
            h.events.try_recv().is_none(),
            "an absent key removes no row and emits no event"
        );
    }

    #[test]
    fn atomic_ops_skip_declared_strict_pk_column() {
        use nodedb_physical::physical_plan::StorageMode;
        use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

        use crate::engine::document::store::CollectionConfig;

        let register_strict = |core: &mut CoreLoop,
                               pk_col: (&str, ColumnType),
                               val_col: (&str, ColumnType)| {
            let schema = StrictSchema::new(vec![
                ColumnDef::required(pk_col.0, pk_col.1).with_primary_key(),
                ColumnDef::required(val_col.0, val_col.1),
            ])
            .expect("schema");
            core.doc_configs.insert(
                (DatabaseId::DEFAULT, TenantId::new(TID), COLLECTION.into()),
                CollectionConfig::new(COLLECTION).with_storage_mode(StorageMode::Strict { schema }),
            );
        };

        let mut h = make_core();
        register_strict(
            &mut h.core,
            ("acct_id", ColumnType::Int64),
            ("balance", ColumnType::Int64),
        );
        seed(
            &mut h.core,
            b"a1",
            &typed_row(&[
                ("acct_id", Value::Integer(1)),
                ("balance", Value::Integer(10)),
            ]),
        );

        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();
        let resp = h.core.execute_kv_incr(
            ctx(&t, b"a1", &check),
            5,
            0,
            KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let row = columns(&stored(&h.core, b"a1"));
        assert_eq!(row.get("acct_id"), Some(&Value::Integer(1)));
        assert_eq!(row.get("balance"), Some(&Value::Integer(15)));

        let resp =
            h.core
                .execute_kv_incr_float(ctx(&t, b"a1", &check), "2.5", &KvCounterShape::Raw);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let row = columns(&stored(&h.core, b"a1"));
        assert_eq!(row.get("acct_id"), Some(&Value::Integer(1)));
        assert_eq!(row.get("balance"), Some(&Value::Float(17.5)));

        let mut h2 = make_core();
        register_strict(
            &mut h2.core,
            ("acct_code", ColumnType::String),
            ("state", ColumnType::String),
        );
        seed(
            &mut h2.core,
            b"s1",
            &typed_row(&[
                ("acct_code", Value::String("pk-1".into())),
                ("state", Value::String("idle".into())),
            ]),
        );

        let resp = h2
            .core
            .execute_kv_cas(ctx(&t, b"s1", &check), b"idle", b"running");
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let row = columns(&stored(&h2.core, b"s1"));
        assert_eq!(row.get("acct_code"), Some(&Value::String("pk-1".into())));
        assert_eq!(row.get("state"), Some(&Value::String("running".into())));

        let resp = h2
            .core
            .execute_kv_getset(ctx(&t, b"s1", &check), b"done", &[]);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let row = columns(&stored(&h2.core, b"s1"));
        assert_eq!(row.get("acct_code"), Some(&Value::String("pk-1".into())));
        assert_eq!(row.get("state"), Some(&Value::String("done".into())));
    }
}
