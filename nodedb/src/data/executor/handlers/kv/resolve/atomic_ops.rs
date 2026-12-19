// SPDX-License-Identifier: BUSL-1.1

//! Resolvers for the KV atomics: `Incr`, `IncrFloat`, `Cas`, `GetSet`. Each
//! post-image comes from `nodedb_physical::kv_atomic::compute`, the same pure functions
//! `KvEngine::{incr, incr_float, cas, getset}` call — recomputing here would
//! let resolve and apply disagree.

use nodedb_physical::kv_atomic::compute;
use nodedb_physical::physical_plan::{KvCounterShape, KvResolveOutcome, KvTtlMode};
use nodedb_types::DatabaseId;

use super::context::{ResolveResult, ResolvedPut, expiry_from_ttl, one, put_mutation};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::atomic::{
    KvAtomicCtx, atomic_error_code, incr_float_reply,
};
use crate::data::executor::handlers::kv::declared_body::fit_kv_image;
use crate::data::executor::handlers::kv::rls::admit_kv_row;
use crate::data::executor::response_codec;
use crate::engine::kv::fitted_counter_f64;

/// Render a stored body for the `current_value` / `old_value` slot of an
/// atomic's reply, exactly as the live handlers do.
fn base64_body(body: Option<&[u8]>) -> Option<String> {
    body.map(|v| base64::Engine::encode(&base64::engine::general_purpose::STANDARD, v))
}

impl CoreLoop {
    /// Resolve `INCR`. The TTL `ttl_mode` arms for this key installs a fresh
    /// expiry; no TTL preserves the existing one, matching `atomic_put` (not
    /// `KvEngine::put`).
    pub(super) fn resolve_kv_incr(
        &self,
        ctx: KvAtomicCtx<'_>,
        delta: i64,
        ttl_ms: u64,
        ttl_mode: KvTtlMode,
        shape: &KvCounterShape,
    ) -> ResolveResult {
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
        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }
        let now_ms = self.kv_ttl_now_ms(task);
        let current = self.kv_resolve_read(did, tid, collection, key, now_ms);
        let ttl_ms = ttl_mode.effective_ttl_ms(ttl_ms, current.is_none());
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let (new_value, computed) =
            compute::incr_with_pk(current.as_deref(), delta, shape, pk_column.as_deref())
                .map_err(|e| atomic_error_code(e.into(), collection))?;
        // The declared column rule fits the computed row, as the live engine
        // gate does. It never changes an integer it accepts.
        let new_bytes = fit_kv_image(&computed, declared)?.unwrap_or(computed);
        admit_kv_row(
            rls_write_check,
            &new_bytes,
            key,
            tid,
            collection,
            &self.crs_context(),
        )?;
        self.check_kv_constraints(did, tid, collection, &new_bytes, key)?;

        let expire_at_ms = if ttl_ms > 0 {
            expiry_from_ttl(ttl_ms, now_ms)
        } else {
            self.kv_resolve_preserved_expiry(did, tid, collection, key)
        };
        let response_payload =
            response_codec::encode_json_as_msgpack(&serde_json::json!({ "value": new_value }))?;
        Ok(one(
            put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key,
                    value: new_bytes,
                    ttl_ms,
                    expire_at_ms,
                    surrogate,
                    precondition: current,
                },
            )?,
            response_payload,
        ))
    }

    /// Resolve `INCR_FLOAT`. Always preserves the key's existing TTL, the
    /// same `ttl_ms = 0` call `KvEngine::incr_float` makes.
    pub(super) fn resolve_kv_incr_float(
        &self,
        ctx: KvAtomicCtx<'_>,
        delta: &str,
        shape: &KvCounterShape,
    ) -> ResolveResult {
        let KvAtomicCtx {
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
            ..
        } = ctx;
        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }
        let now_ms = self.kv_read_now_ms();
        let current = self.kv_resolve_read(did, tid, collection, key, now_ms);
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let (computed_value, computed) =
            compute::incr_float_with_pk(current.as_deref(), delta, shape, pk_column.as_deref())
                .map_err(|e| atomic_error_code(e.into(), collection))?;
        // The declared column rule fits the computed row, as the live engine
        // gate does, and the reply carries the value the fitted row stores.
        let (new_value, new_bytes) = match fit_kv_image(&computed, declared)? {
            None => (computed_value, computed),
            Some(fitted) => (
                fitted_counter_f64(computed_value, &computed, &fitted),
                fitted,
            ),
        };
        admit_kv_row(
            rls_write_check,
            &new_bytes,
            key,
            tid,
            collection,
            &self.crs_context(),
        )?;
        self.check_kv_constraints(did, tid, collection, &new_bytes, key)?;

        let response_payload =
            response_codec::encode_json_as_msgpack(&incr_float_reply(new_value, &new_bytes))?;
        Ok(one(
            put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key,
                    value: new_bytes,
                    ttl_ms: 0,
                    expire_at_ms: self.kv_resolve_preserved_expiry(did, tid, collection, key),
                    surrogate,
                    precondition: current,
                },
            )?,
            response_payload,
        ))
    }

    /// Resolve `CAS`. A mismatch resolves to zero mutations and a reply
    /// reporting failure; it still goes through the propose loop as a no-op
    /// entry so replicas agree on a statement that wrote nothing.
    pub(super) fn resolve_kv_cas(
        &self,
        ctx: KvAtomicCtx<'_>,
        expected: &[u8],
        new_value: &[u8],
    ) -> ResolveResult {
        let KvAtomicCtx {
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
            ..
        } = ctx;
        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }
        let now_ms = self.kv_read_now_ms();
        let current = self.kv_resolve_read(did, tid, collection, key, now_ms);
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let (matches, computed) = compute::cas_with_pk(
            current.as_deref(),
            expected,
            new_value,
            pk_column.as_deref(),
        )
        .map_err(|e| atomic_error_code(e.into(), collection))?;
        // Fitted and decided on the image the swap stores, same as
        // `execute_kv_cas`: a swap into a typed row stores the row, not
        // `new_value` itself.
        let write_bytes = if matches {
            let fitted = fit_kv_image(&computed, declared)?.unwrap_or(computed);
            admit_kv_row(
                rls_write_check,
                &fitted,
                key,
                tid,
                collection,
                &self.crs_context(),
            )?;
            self.check_kv_constraints(did, tid, collection, &fitted, key)?;
            fitted
        } else {
            computed
        };

        let response_payload = response_codec::encode_json_as_msgpack(&serde_json::json!({
            "success": matches,
            "current_value": base64_body(current.as_deref()),
        }))?;

        if !matches {
            return Ok(KvResolveOutcome {
                mutations: Vec::new(),
                response_payload,
            });
        }
        Ok(one(
            put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key,
                    value: write_bytes,
                    ttl_ms: 0,
                    expire_at_ms: self.kv_resolve_preserved_expiry(did, tid, collection, key),
                    surrogate,
                    precondition: current,
                },
            )?,
            response_payload,
        ))
    }

    /// Resolve `GETSET`. The old value is gated by `rls_filters` here — a row
    /// the policy hides comes back absent, matching `execute_kv_getset`.
    pub(super) fn resolve_kv_getset(
        &self,
        ctx: KvAtomicCtx<'_>,
        new_value: &[u8],
        rls_filters: &[u8],
    ) -> ResolveResult {
        let KvAtomicCtx {
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
            ..
        } = ctx;
        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }
        let now_ms = self.kv_read_now_ms();
        let old = self.kv_resolve_read(did, tid, collection, key, now_ms);
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let computed = compute::getset_with_pk(old.as_deref(), new_value, pk_column.as_deref())
            .map_err(|e| atomic_error_code(e.into(), collection))?;
        // Fitted and decided on the image the write stores, same as
        // `execute_kv_getset`.
        let write_bytes = fit_kv_image(&computed, declared)?.unwrap_or(computed);
        admit_kv_row(
            rls_write_check,
            &write_bytes,
            key,
            tid,
            collection,
            &self.crs_context(),
        )?;
        self.check_kv_constraints(did, tid, collection, &write_bytes, key)?;

        let disclosable_old = match &old {
            Some(bytes) => match self.row_passes_rls(bytes, rls_filters) {
                Ok(true) => old.as_deref(),
                Ok(false) => None,
                Err(e) => {
                    return Err(ErrorCode::from(e));
                }
            },
            None => None,
        };
        let response_payload = response_codec::encode_json_as_msgpack(
            &serde_json::json!({ "old_value": base64_body(disclosable_old) }),
        )?;

        Ok(one(
            put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key,
                    value: write_bytes,
                    ttl_ms: 0,
                    expire_at_ms: self.kv_resolve_preserved_expiry(did, tid, collection, key),
                    surrogate,
                    precondition: old,
                },
            )?,
            response_payload,
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::data::executor::core_loop::CoreLoop;
    use std::sync::Arc;

    use nodedb_physical::physical_plan::KvOp;
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

    use crate::bridge::envelope::{PhysicalPlan, Status};
    use crate::data::executor::task::ExecutionTask;
    use crate::types::{DatabaseId, TenantId, VShardId};

    const TID: u64 = 1;
    const COLLECTION: &str = "kv_resolved";

    struct CoreHarness {
        core: CoreLoop,
        _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
        _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    fn make_core() -> CoreHarness {
        use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
        use nodedb_bridge::buffer::RingBuffer;

        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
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
        CoreHarness {
            core,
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

    fn seed(core: &mut CoreLoop, collection: &str, key: &[u8], value: &[u8]) {
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection,
                key,
                value,
                ttl_ms: 0,
                now_ms: crate::engine::kv::current_ms(),
                surrogate: crate::engine::kv::test_support::row_surrogate(key),
            })
            .expect("a bound row writes");
    }

    fn stored(core: &CoreLoop, collection: &str, key: &[u8]) -> Option<Vec<u8>> {
        core.kv_engine
            .get(did(), TID, collection, key, crate::engine::kv::current_ms())
    }

    /// A raw counter body: the decimal text of `v`.
    fn i64_bytes(v: i64) -> Vec<u8> {
        v.to_string().into_bytes()
    }

    /// Run the resolve handler and decode its outcome.
    fn resolve(h: &CoreHarness, op: &KvOp) -> nodedb_physical::physical_plan::KvResolveOutcome {
        let t = task();
        let resp = h.core.execute_kv_resolve_write(&t, did(), TID, op);
        assert_eq!(
            resp.status,
            Status::Ok,
            "resolve failed: {:?}",
            resp.error_code
        );
        zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode resolve outcome")
    }

    /// Apply an already-resolved outcome, as a replica does.
    fn apply(
        h: &mut CoreHarness,
        outcome: &nodedb_physical::physical_plan::KvResolveOutcome,
    ) -> crate::bridge::envelope::Response {
        let t = task();
        h.core.execute_kv_resolved_write(
            &t,
            did(),
            TID,
            &outcome.mutations,
            &outcome.response_payload,
            &RlsWriteCheck::decided_earlier_in_request(),
        )
    }

    fn incr_op(key: &[u8], delta: i64) -> KvOp {
        KvOp::Incr {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: key.to_vec(),
            delta,
            ttl_ms: 0,
            ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        }
    }

    #[test]
    fn incr_resolves_to_the_computed_post_image_and_applies_it() {
        let mut h = make_core();
        seed(&mut h.core, COLLECTION, b"counter", &i64_bytes(5));

        let outcome = resolve(&h, &incr_op(b"counter", 3));
        assert_eq!(outcome.mutations.len(), 1);
        match &outcome.mutations[0] {
            nodedb_physical::physical_plan::KvResolvedMutation::Put {
                collection,
                key,
                value,
                precondition,
                ..
            } => {
                assert_eq!(collection.as_str(), COLLECTION);
                assert_eq!(key.as_slice(), b"counter");
                assert_eq!(value, &i64_bytes(8), "post-image must be 5 + 3");
                assert_eq!(
                    precondition.as_deref(),
                    Some(i64_bytes(5).as_slice()),
                    "precondition must pin the exact image the resolve read"
                );
            }
            other => panic!("expected a Put mutation, got {other:?}"),
        }

        let resp = apply(&mut h, &outcome);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, COLLECTION, b"counter"), Some(i64_bytes(8)));
        assert_eq!(
            resp.payload.as_bytes(),
            outcome.response_payload.as_slice(),
            "the apply must hand back the resolved payload verbatim"
        );
    }

    #[test]
    fn cas_mismatch_resolves_to_zero_mutations_and_still_replies() {
        let mut h = make_core();
        let stored_value = zerompk::to_msgpack_vec(&"actual").expect("encode");
        seed(&mut h.core, COLLECTION, b"slot", &stored_value);

        let op = KvOp::Cas {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"slot".to_vec(),
            expected: b"not-the-stored-value".to_vec(),
            new_value: b"next".to_vec(),
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        };
        let outcome = resolve(&h, &op);
        assert!(
            outcome.mutations.is_empty(),
            "a CAS that did not match writes nothing"
        );
        assert!(
            !outcome.response_payload.is_empty(),
            "it still owes the caller its failure reply"
        );

        let reported: serde_json::Value =
            nodedb_types::json_from_msgpack(&outcome.response_payload).expect("decode cas reply");
        assert_eq!(reported["success"], serde_json::json!(false));

        let resp = apply(&mut h, &outcome);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, COLLECTION, b"slot"), Some(stored_value));
    }

    #[test]
    fn cas_match_resolves_to_one_put() {
        let mut h = make_core();
        seed(&mut h.core, COLLECTION, b"slot", b"actual");

        let op = KvOp::Cas {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"slot".to_vec(),
            expected: b"actual".to_vec(),
            new_value: b"next".to_vec(),
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        };
        let outcome = resolve(&h, &op);
        assert_eq!(outcome.mutations.len(), 1);

        let resp = apply(&mut h, &outcome);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, COLLECTION, b"slot"), Some(b"next".to_vec()));
    }
}
