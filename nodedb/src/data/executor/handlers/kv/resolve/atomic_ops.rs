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
        let (current, live_expiry): (Option<Vec<u8>>, Option<u64>) = self
            .kv_resolve_row(did, tid, collection, key, now_ms)
            .unzip();
        let ttl_ms = ttl_mode.effective_ttl_ms(ttl_ms, current.is_none());
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let (new_value, computed) =
            compute::incr_with_pk(current.as_deref(), delta, shape, pk_column.as_deref())
                .map_err(|e| atomic_error_code(e.into(), collection))?;
        // The declared column rule fits the computed row, as the live engine
        // gate does. It never changes an integer it accepts.
        let new_bytes = fit_kv_image(&computed, declared)?.unwrap_or(computed);
        self.admit_kv_image(rls_write_check, &new_bytes, key, did, tid, collection)?;
        self.check_kv_constraints(did, tid, collection, &new_bytes, key)?;

        // An armed TTL replaces the expiry. A preserved one must still be the
        // stored one at apply.
        let (expire_at_ms, expected_expiry) = if ttl_ms > 0 {
            (expiry_from_ttl(ttl_ms, now_ms), None)
        } else {
            (live_expiry.unwrap_or(0), live_expiry)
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
            )?
            .expecting_expiry(expected_expiry),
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
        let (current, live_expiry): (Option<Vec<u8>>, Option<u64>) = self
            .kv_resolve_row(did, tid, collection, key, now_ms)
            .unzip();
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
        self.admit_kv_image(rls_write_check, &new_bytes, key, did, tid, collection)?;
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
                    expire_at_ms: live_expiry.unwrap_or(0),
                    surrogate,
                    precondition: current,
                },
            )?
            .expecting_expiry(live_expiry),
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
        let (current, live_expiry): (Option<Vec<u8>>, Option<u64>) = self
            .kv_resolve_row(did, tid, collection, key, now_ms)
            .unzip();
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
            self.admit_kv_image(rls_write_check, &fitted, key, did, tid, collection)?;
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
                    expire_at_ms: live_expiry.unwrap_or(0),
                    surrogate,
                    precondition: current,
                },
            )?
            .expecting_expiry(live_expiry),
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
        let (old, live_expiry): (Option<Vec<u8>>, Option<u64>) = self
            .kv_resolve_row(did, tid, collection, key, now_ms)
            .unzip();
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let computed = compute::getset_with_pk(old.as_deref(), new_value, pk_column.as_deref())
            .map_err(|e| atomic_error_code(e.into(), collection))?;
        // Fitted and decided on the image the write stores, same as
        // `execute_kv_getset`.
        let write_bytes = fit_kv_image(&computed, declared)?.unwrap_or(computed);
        self.admit_kv_image(rls_write_check, &write_bytes, key, did, tid, collection)?;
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
                    expire_at_ms: live_expiry.unwrap_or(0),
                    surrogate,
                    precondition: old,
                },
            )?
            .expecting_expiry(live_expiry),
            response_payload,
        ))
    }
}

#[cfg(test)]
#[path = "atomic_ops_tests.rs"]
mod tests;
