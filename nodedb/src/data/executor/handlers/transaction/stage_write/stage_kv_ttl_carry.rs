// SPDX-License-Identifier: BUSL-1.1

//! TTL carry-over helpers for staged KV writes.
//!
//! `expire_at_ms` lives outside the value body, so a staged write that
//! replaces a value must also decide the staged TTL delta: keep the live
//! base TTL, apply a new `ttl_ms`, or clear any prior staged TTL.

use super::context::StageCtx;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::StagedTtl;

impl CoreLoop {
    /// Preserve a live base key's existing `expire_at_ms` when an atomic
    /// write (`Incr` with `ttl_ms == 0`, `IncrFloat`, `Cas`, `GetSet`) runs
    /// before any value or TTL delta was staged for the key.
    pub(super) fn preserve_kv_base_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
    ) -> crate::Result<()> {
        let (has_staged_value, has_staged_ttl, base_visible) =
            match self.txn_overlays.get(&ctx.txn_id) {
                Some(overlay) => (
                    overlay.get(&ctx.coll_key, ctx.surrogate.0)?.is_some(),
                    overlay.get_ttl(&ctx.coll_key, ctx.surrogate.0)?.is_some(),
                    overlay.base_visible(&ctx.coll_key),
                ),
                None => (false, false, true),
            };
        if has_staged_value || has_staged_ttl || !base_visible {
            return Ok(());
        }
        let Some(meta) = self
            .kv_engine
            .get_ttl_meta(ctx.database_id, ctx.tid, ctx.collection, key)
        else {
            return Ok(());
        };
        if meta.has_ttl && meta.expire_at_ms > self.kv_read_now_ms() {
            self.txn_overlay_mut(ctx.txn_id).set_ttl(
                ctx.coll_key.clone(),
                ctx.surrogate.0,
                &ctx.document_id,
                StagedTtl::ExpireAt(meta.expire_at_ms),
            )?;
        }
        Ok(())
    }

    /// Stage the TTL an `Incr` carries: a non-zero `ttl_ms` replaces it, zero
    /// keeps the live base TTL.
    pub(super) fn stage_kv_incr_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        ttl_ms: u64,
    ) -> crate::Result<()> {
        if ttl_ms > 0 {
            self.stage_kv_ttl_side_effect(ctx, ttl_ms)
        } else {
            self.preserve_kv_base_ttl(ctx, key)
        }
    }

    /// Clear any prior staged TTL on `ctx`, then stage `bytes` as its value.
    pub(super) fn stage_put_clearing_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        bytes: Vec<u8>,
    ) -> crate::Result<()> {
        self.stage_kv_ttl_side_effect(ctx, 0)?;
        self.stage_put(ctx, bytes)
    }

    /// Clear any prior staged TTL on `ctx`, then stage a tombstone for it.
    pub(super) fn stage_tombstone_clearing_ttl(&mut self, ctx: &StageCtx<'_>) -> crate::Result<()> {
        self.stage_kv_ttl_side_effect(ctx, 0)?;
        self.txn_overlay_mut(ctx.txn_id).insert_tombstone(
            ctx.coll_key.clone(),
            ctx.surrogate.0,
            &ctx.document_id,
        )
    }
}
