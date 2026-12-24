// SPDX-License-Identifier: BUSL-1.1

//! TTL carry-over helpers for staged KV writes.
//!
//! `expire_at_ms` lives outside the value body, so a staged write that
//! replaces a value must also decide the staged TTL delta: keep a live base
//! or staged TTL, apply a new `ttl_ms`, or clear any prior staged TTL.

use nodedb_physical::physical_plan::KvZeroTtl;
use nodedb_types::RowIdentity;

use super::context::StageCtx;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::engine::kv::entry::NO_EXPIRY;
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// Preserve a live base key's existing `expire_at_ms` when a TTL-keeping
    /// write runs before any value or TTL delta was staged for the key.
    pub(super) fn preserve_kv_base_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
    ) -> crate::Result<()> {
        self.preserve_kv_base_ttl_for_slot(
            ctx.txn_id,
            &ctx.coll_key,
            ctx.surrogate.0,
            &ctx.document_id,
            key,
        )
    }

    /// Slot-addressed sibling of [`Self::preserve_kv_base_ttl`] for predicate
    /// updates that resolve their overlay slot without a [`StageCtx`].
    pub(super) fn preserve_kv_base_ttl_for_slot(
        &mut self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        surrogate: u32,
        doc_id: &RowIdentity,
        key: &[u8],
    ) -> crate::Result<()> {
        let (has_staged_value, has_staged_ttl, base_visible) = match self.txn_overlays.get(&txn_id)
        {
            Some(overlay) => (
                overlay.get(coll_key, surrogate)?.is_some(),
                overlay.get_ttl(coll_key, surrogate)?.is_some(),
                overlay.base_visible(coll_key),
            ),
            None => (false, false, true),
        };
        if has_staged_value || has_staged_ttl || !base_visible {
            return Ok(());
        }
        let live_expiry = self.kv_engine.live_expiry_at(
            coll_key.0.as_u64(),
            coll_key.1.as_u64(),
            &coll_key.2,
            key,
            self.kv_read_now_ms(),
        );
        if live_expiry != NO_EXPIRY {
            self.txn_overlay_mut(txn_id).set_ttl(
                coll_key.clone(),
                surrogate,
                doc_id,
                StagedTtl::ExpireAt(live_expiry),
            )?;
        }
        Ok(())
    }

    /// Stage the TTL side-effect for a KV write carrying `(ttl_ms, zero_ttl)`:
    /// positive `ttl_ms` arms a new expiry, `zero_ttl == Preserve` keeps any
    /// prior staged or live base expiry, and `zero_ttl == Clear` clears any
    /// prior staged expiry to `Persist`.
    pub(super) fn stage_kv_write_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        ttl_ms: u64,
        zero_ttl: KvZeroTtl,
    ) -> crate::Result<()> {
        if ttl_ms > 0 {
            self.stage_kv_ttl_side_effect(ctx, ttl_ms)
        } else {
            match zero_ttl {
                KvZeroTtl::Preserve => self.preserve_kv_base_ttl(ctx, key),
                KvZeroTtl::Clear => self.stage_kv_ttl_side_effect(ctx, 0),
            }
        }
    }

    /// Stage the TTL an `Incr` carries: a non-zero `ttl_ms` replaces it, zero
    /// keeps the live base TTL.
    pub(super) fn stage_kv_incr_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        ttl_ms: u64,
    ) -> crate::Result<()> {
        self.stage_kv_write_ttl(ctx, key, ttl_ms, KvZeroTtl::Preserve)
    }

    /// Preserve any prior staged or live base TTL on `ctx`, then stage `bytes`.
    pub(super) fn stage_put_preserving_ttl(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        bytes: Vec<u8>,
    ) -> crate::Result<()> {
        self.preserve_kv_base_ttl(ctx, key)?;
        self.stage_put(ctx, bytes)
    }

    /// Stage `bytes` on `ctx`, installing `carried_expiry` when `Some` and
    /// otherwise preserving any prior staged or live base TTL on `ctx`.
    pub(super) fn stage_put_with_carried_expiry(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        carried_expiry: Option<u64>,
        bytes: Vec<u8>,
    ) -> crate::Result<()> {
        match carried_expiry {
            Some(expire_at_ms) => {
                self.txn_overlay_mut(ctx.txn_id).set_ttl(
                    ctx.coll_key.clone(),
                    ctx.surrogate.0,
                    &ctx.document_id,
                    StagedTtl::ExpireAt(expire_at_ms),
                )?;
                self.stage_put(ctx, bytes)
            }
            None => self.stage_put_preserving_ttl(ctx, key, bytes),
        }
    }

    /// The live absolute expiry instant of `key` under BASE ∪ OVERLAY at the
    /// current read instant, or `None` when persistent or expired.
    pub(super) fn stage_kv_live_expiry(
        &self,
        ctx: &StageCtx<'_>,
        key: &[u8],
    ) -> crate::Result<Option<u64>> {
        let now_ms = self.kv_read_now_ms();
        let (has_staged_value, staged_ttl, base_visible) = match self.txn_overlays.get(&ctx.txn_id)
        {
            Some(overlay) => (
                overlay.get(&ctx.coll_key, ctx.surrogate.0)?.is_some(),
                overlay.get_ttl(&ctx.coll_key, ctx.surrogate.0)?,
                overlay.base_visible(&ctx.coll_key),
            ),
            None => (false, None, true),
        };
        if let Some(ttl) = staged_ttl {
            return Ok(match ttl {
                StagedTtl::ExpireAt(ms) if ms > now_ms => Some(ms),
                StagedTtl::ExpireAt(_) | StagedTtl::Persist => None,
            });
        }
        if has_staged_value || !base_visible {
            return Ok(None);
        }
        let live_expiry =
            self.kv_engine
                .live_expiry_at(ctx.database_id, ctx.tid, ctx.collection, key, now_ms);
        Ok((live_expiry != NO_EXPIRY).then_some(live_expiry))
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
