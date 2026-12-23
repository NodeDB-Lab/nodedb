// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for the KV counters `Incr` and `IncrFloat`.
//!
//! Each handler resolves the current value under BASE ∪ OVERLAY via
//! [`CoreLoop::resolve_kv_current`], computes the new value with the same pure
//! function the autocommit engine calls (`nodedb_physical::kv_atomic::compute`)
//! so a staged value and its COMMIT-time replay never diverge, and stages the
//! new bytes via [`CoreLoop::stage_put`]. The TTL an `Incr` arms is decided
//! from the same read, as the engine decides it at COMMIT.

use nodedb_physical::kv_atomic::compute as atomic_compute;
use nodedb_physical::physical_plan::KvCounterShape;

use super::context::StageCtx;
use super::stage_kv_atomic::{ImageRules, stage_fit_kv_image};
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::atomic::incr_float_reply;
use crate::data::executor::handlers::kv::declared_body::fit_kv_image;
use crate::engine::kv::{IncrStep, fitted_counter_f64};

impl CoreLoop {
    // ── Incr / IncrFloat: read-modify-write, computed via the shared engine
    //    value-computation module so staged == commit-replay ─────────────

    pub(super) fn stage_kv_incr(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        step: IncrStep<'_>,
        (rls_write_check, declared): ImageRules<'_>,
    ) -> Response {
        let IncrStep {
            delta,
            ttl_ms,
            ttl_mode,
            shape,
        } = step;
        let current = match self.resolve_kv_current(ctx, key) {
            Ok(current) => current,
            Err(e) => return self.response_error(ctx.task, e),
        };
        // The TTL `ttl_mode` arms is decided from the same read the value is
        // computed from, as the engine decides it at COMMIT.
        let staged_ttl_ms = ttl_mode.effective_ttl_ms(ttl_ms, current.is_none());
        let pk_column = self
            .kv_row_shape_of(ctx.database_id, ctx.tid, ctx.collection)
            .declared_pk;
        match atomic_compute::incr_with_pk(current.as_deref(), delta, shape, pk_column.as_deref()) {
            Ok((new_i64, computed)) => {
                let new_bytes = match stage_fit_kv_image(computed, declared) {
                    Ok(bytes) => bytes,
                    Err(e) => return self.response_error(ctx.task, e),
                };
                if let Err(e) =
                    self.stage_admit_and_check_kv_image(ctx, key, &new_bytes, rls_write_check)
                {
                    return self.response_error(ctx.task, e);
                }
                if let Err(e) =
                    crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, &new_bytes)
                {
                    return self.response_error(ctx.task, e);
                }
                if let Err(e) = self.stage_kv_incr_ttl(ctx, key, staged_ttl_ms) {
                    return self.response_error(ctx.task, e);
                }
                if let Err(e) = self.stage_put(ctx, new_bytes) {
                    return self.response_error(ctx.task, e);
                }
                self.kv_atomic_json_response(ctx.task, &serde_json::json!({ "value": new_i64 }))
            }
            Err(e) => self.response_atomic_error(ctx.task, ctx.collection, e.into()),
        }
    }

    pub(super) fn stage_kv_incr_float(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        delta: &str,
        shape: &KvCounterShape,
        (rls_write_check, declared): ImageRules<'_>,
    ) -> Response {
        let current = match self.resolve_kv_current(ctx, key) {
            Ok(current) => current,
            Err(e) => return self.response_error(ctx.task, e),
        };
        let pk_column = self
            .kv_row_shape_of(ctx.database_id, ctx.tid, ctx.collection)
            .declared_pk;
        match atomic_compute::incr_float_with_pk(
            current.as_deref(),
            delta,
            shape,
            pk_column.as_deref(),
        ) {
            Ok((computed_f64, computed)) => {
                let (new_f64, new_bytes) = match fit_kv_image(&computed, declared) {
                    Ok(None) => (computed_f64, computed),
                    Ok(Some(fitted)) => {
                        (fitted_counter_f64(computed_f64, &computed, &fitted), fitted)
                    }
                    Err(e) => return self.response_error(ctx.task, e),
                };
                if let Err(e) =
                    self.stage_admit_and_check_kv_image(ctx, key, &new_bytes, rls_write_check)
                {
                    return self.response_error(ctx.task, e);
                }
                if let Err(e) =
                    crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, &new_bytes)
                {
                    return self.response_error(ctx.task, e);
                }
                let reply = incr_float_reply(new_f64, &new_bytes);
                if let Err(e) = self.preserve_kv_base_ttl(ctx, key) {
                    return self.response_error(ctx.task, e);
                }
                if let Err(e) = self.stage_put(ctx, new_bytes) {
                    return self.response_error(ctx.task, e);
                }
                self.kv_atomic_json_response(ctx.task, &reply)
            }
            Err(e) => self.response_atomic_error(ctx.task, ctx.collection, e.into()),
        }
    }

    /// Decide one staged KV image against the compiled write policy, naming
    /// the row by the overlay's own doc-id so a rejection reports the same
    /// identity the overlay filed it under.
    ///
    /// `pub(super)` so every KV staging handler in this directory decides its
    /// image the same way rather than re-deriving the call.
    pub(super) fn stage_admit_kv_image(
        &self,
        ctx: &StageCtx<'_>,
        image: &[u8],
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> crate::Result<()> {
        self.stage_admit_kv_write(
            rls_write_check,
            image,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        )
    }

    /// Decide one staged KV row body against the compiled RLS write policy.
    /// KV values are always MessagePack/raw bytes, never Binary Tuple, even when
    /// the collection has a declared strict schema for its named primary key.
    pub(in crate::data::executor) fn stage_admit_kv_write(
        &self,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        body: &[u8],
        identity: &crate::engine::document::store::RowIdentity,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        let raw = self.kv_raw_column(database_id, tid, collection);
        crate::data::executor::handlers::rls_write_gate::admit_stored_row(
            rls_write_check,
            crate::data::executor::handlers::rls_write_gate::GatedRow {
                body: &raw.named_body(body)?,
                identity,
                strict_schema: None,
                identity_column: &self.identity_column(database_id, tid, collection),
            },
            tid,
            collection,
            &self.crs_context(),
        )
    }

    /// Admit and `CHECK`-validate a staged KV post-image.
    pub(super) fn stage_admit_and_check_kv_image(
        &self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        image: &[u8],
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> crate::Result<()> {
        self.stage_admit_kv_image(ctx, image, rls_write_check)?;
        self.check_kv_constraints(ctx.database_id, ctx.tid, ctx.collection, image, key)
            .map_err(crate::Error::DataPlane)
    }
}
