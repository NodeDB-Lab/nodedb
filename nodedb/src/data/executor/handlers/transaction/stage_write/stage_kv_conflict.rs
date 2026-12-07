// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for the KV `InsertOnConflictUpdate`.
//!
//! Split out of `stage_kv.rs` to keep that file under the per-file line
//! budget, the same way `stage_kv_atomic.rs` / `stage_kv_transfer.rs` /
//! `stage_kv_ttl.rs` / `stage_kv_delete.rs` were.
//!
//! Unlike the plain `Put` / `Insert` / `InsertIfAbsent` staging in
//! `stage_kv.rs`, this op has to resolve the current row (via
//! `resolve_kv_current`, BASE ∪ OVERLAY) and merge it through the same
//! `merge_kv_conflict_body` the base (non-staged) handler uses -- all
//! before the RLS write check and the actual staged put, since the write
//! policy has to decide the row image staging produced, not one COMMIT
//! re-derives later.

use nodedb_physical::physical_plan::UpdateValue;

use super::context::StageCtx;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::conflict_merge::merge_kv_conflict_body;
use crate::data::executor::handlers::kv::rls::admit_kv_row;

impl CoreLoop {
    // ── InsertOnConflictUpdate: resolve current, merge, tag by outcome ──────

    pub(super) fn stage_kv_insert_on_conflict_update(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        value: &[u8],
        updates: &[(String, UpdateValue)],
        ttl_ms: u64,
        (rls_write_check, declared): super::stage_kv_atomic::ImageRules<'_>,
    ) -> Response {
        let existing = match self.resolve_kv_current(ctx, key) {
            Ok(existing) => existing,
            Err(e) => return self.response_error(ctx.task, e),
        };
        if let Some(prior) = existing.as_deref()
            && let Err(e) = admit_kv_row(
                rls_write_check,
                prior,
                key,
                ctx.tid,
                ctx.collection,
                &self.crs_context(),
            )
        {
            return self.response_error(ctx.task, e);
        }
        let op = if existing.is_some() {
            "update"
        } else {
            "insert"
        };
        let stored_bytes = match merge_kv_conflict_body(
            existing.as_deref(),
            value,
            updates,
            declared,
            &self.crs_context(),
        ) {
            Ok(b) => b,
            Err(e) => return self.response_error(ctx.task, e),
        };

        // Staging decides both the replaced row above and the merged image
        // COMMIT installs.
        if let Err(e) = admit_kv_row(
            rls_write_check,
            &stored_bytes,
            key,
            ctx.tid,
            ctx.collection,
            &self.crs_context(),
        ) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) =
            self.check_kv_constraints(ctx.database_id, ctx.tid, ctx.collection, &stored_bytes, key)
        {
            return self.response_error(ctx.task, e);
        }

        if let Err(e) = crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, &stored_bytes)
        {
            return self.response_error(ctx.task, e);
        }
        // `ttl_ms` applies unconditionally, on both the insert and the
        // update branch above -- mirrors `execute_kv_insert_on_conflict_update`,
        // which passes `ttl_ms` straight into `kv_engine.put(..)` regardless
        // of whether `existing_bytes` was `None` or `Some`.
        if let Err(e) = self
            .stage_kv_ttl_side_effect(ctx, ttl_ms)
            .and_then(|()| self.stage_put(ctx, stored_bytes))
        {
            return self.response_error(ctx.task, e);
        }

        self.response_affected_with_op(ctx.task, 1, op)
    }
}
