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
        let (has_staged_value, staged_ttl, base_visible) = match self.txn_overlays.get(&txn_id) {
            Some(overlay) => (
                overlay.get(coll_key, surrogate)?.is_some(),
                overlay.get_ttl(coll_key, surrogate)?,
                overlay.base_visible(coll_key),
            ),
            None => (false, None, true),
        };
        if matches!(staged_ttl, Some(StagedTtl::ExpireAt(t)) if t <= self.kv_read_now_ms()) {
            // An earlier staged EXPIRE already elapsed: clear it so a fresh
            // overwrite with `ttl_ms == 0` is persistent rather than hidden.
            self.txn_overlay_mut(txn_id).set_ttl(
                coll_key.clone(),
                surrogate,
                doc_id,
                StagedTtl::Persist,
            )?;
            return Ok(());
        }
        if has_staged_value || staged_ttl.is_some() || !base_visible {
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

    /// The absolute expiry the present row of `key` holds under BASE ∪
    /// OVERLAY, `0` for none.
    pub(super) fn stage_kv_expiry_of(&self, ctx: &StageCtx<'_>, key: &[u8]) -> crate::Result<u64> {
        if let Some(overlay) = self.txn_overlays.get(&ctx.txn_id) {
            match overlay.get_ttl_by_doc_id(&ctx.coll_key, &ctx.document_id)? {
                Some(StagedTtl::ExpireAt(at)) => return Ok(at),
                Some(StagedTtl::Persist) => return Ok(0),
                None => {}
            }
            // A staged value with no TTL delta is permanent.
            if overlay
                .get_by_doc_id(&ctx.coll_key, &ctx.document_id)?
                .is_some()
            {
                return Ok(0);
            }
        }
        Ok(self
            .kv_engine
            .stored_expiry_ms(ctx.database_id, ctx.tid, ctx.collection, key))
    }

    /// Stage `expire_at_ms` as the absolute expiry of `ctx`, `0` for none.
    pub(super) fn stage_kv_absolute_expiry(
        &mut self,
        ctx: &StageCtx<'_>,
        expire_at_ms: u64,
    ) -> crate::Result<()> {
        if expire_at_ms == 0 {
            return self.stage_kv_ttl_side_effect(ctx, 0);
        }
        self.txn_overlay_mut(ctx.txn_id).set_ttl(
            ctx.coll_key.clone(),
            ctx.surrogate.0,
            &ctx.document_id,
            StagedTtl::ExpireAt(expire_at_ms),
        )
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
