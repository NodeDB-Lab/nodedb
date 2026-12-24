// SPDX-License-Identifier: BUSL-1.1

//! Collision-free slot and planner-surrogate resolution for KV staging.

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::Surrogate;

use super::context::StageCtx;
use super::stage_kv::kv_row_identity;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// Build a [`StageCtx`] for a KV key using its existing overlay slot if
    /// already staged, else its non-zero planner or base surrogate when free,
    /// else a freshly allocated collision-free slot. Never discards a valid
    /// `planner_surrogate`: records it on `ctx.wal_surrogate` whenever non-zero
    /// so `resolve::kv` writes the exact planned surrogate into the WAL.
    pub(super) fn kv_stage_ctx_resolved<'a>(
        &mut self,
        task: &'a ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &'a str,
        key: &[u8],
        planner_surrogate: Option<Surrogate>,
    ) -> crate::Result<StageCtx<'a>> {
        let doc_id = kv_row_identity(key);
        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        let valid_planner = planner_surrogate.filter(|s| s.as_u32() != 0);
        let bound = match self.txn_overlays.get(&txn_id) {
            Some(overlay) => overlay.surrogate_for_doc_id(&coll_key, &doc_id)?,
            None => None,
        };
        let slot = match bound {
            Some(existing) => existing,
            None => {
                let candidate = match valid_planner {
                    Some(ps) => Some(ps.0),
                    None => self
                        .kv_engine
                        .get_with_surrogate(
                            task.request.database_id.as_u64(),
                            tid,
                            collection,
                            key,
                            self.kv_read_now_ms(),
                        )
                        .map(|(_, s)| s.0)
                        .filter(|&s| s != 0),
                };
                let occupied = match candidate {
                    Some(c) => self
                        .txn_overlays
                        .get(&txn_id)
                        .map(|overlay| overlay.slot_occupied(&coll_key, c))
                        .transpose()?
                        .unwrap_or(false),
                    None => true,
                };
                match candidate {
                    Some(c) if !occupied => c,
                    _ => self.txn_overlay_mut(txn_id).allocate_slot(&coll_key)?,
                }
            }
        };
        let mut ctx = StageCtx::new(task, tid, txn_id, collection, doc_id, Surrogate::new(slot))
            .into_kv_row();
        if let Some(ps) = valid_planner {
            ctx = ctx.with_wal_surrogate(ps);
        }
        Ok(ctx)
    }

    /// Record the KV collections `op` names in the overlay it staged into, so
    /// a read finds the engine of a collection with no committed row. An op
    /// that staged nothing opens no overlay.
    pub(super) fn mark_staged_kv_collections(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &KvOp,
    ) {
        let Some(overlay) = self.txn_overlays.get_mut(&txn_id) else {
            return;
        };
        let destination = match op {
            KvOp::TransferItem {
                dest_collection, ..
            } => Some(dest_collection.as_str()),
            _ => None,
        };
        for collection in op.collection().into_iter().chain(destination) {
            overlay.mark_key_value((
                task.request.database_id,
                TenantId::new(tid),
                collection.to_string(),
            ));
        }
    }

    /// Reallocate `dest`'s staging slot when staging two distinct keys from the
    /// same collection together and both initially resolved to one slot.
    pub(super) fn disambiguate_dest_kv_ctx(
        &mut self,
        source_ctx: &StageCtx<'_>,
        source_key: &[u8],
        dest_ctx: &mut StageCtx<'_>,
        dest_key: &[u8],
        planner_surrogate: Surrogate,
    ) -> crate::Result<()> {
        if source_ctx.coll_key == dest_ctx.coll_key
            && source_key != dest_key
            && dest_ctx.surrogate == source_ctx.surrogate
        {
            let slot = self
                .txn_overlay_mut(dest_ctx.txn_id)
                .allocate_slot(&dest_ctx.coll_key)?;
            dest_ctx.wal_surrogate = (planner_surrogate.as_u32() != 0)
                .then_some(planner_surrogate)
                .or(dest_ctx.wal_surrogate);
            dest_ctx.surrogate = Surrogate::new(slot);
        }
        Ok(())
    }

    /// Whether `txn_id` holds a staged KV `ExpireAt` for `(coll_key, doc_id)`
    /// that has already elapsed at `self.kv_read_now_ms()`.
    pub(super) fn stage_kv_ttl_expired(
        &self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        doc_id: &nodedb_types::RowIdentity,
    ) -> crate::Result<bool> {
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(false);
        };
        Ok(matches!(
            overlay.get_ttl_by_doc_id(coll_key, doc_id)?,
            Some(crate::data::executor::handlers::transaction::overlay::StagedTtl::ExpireAt(t))
                if t <= self.kv_read_now_ms()
        ))
    }

    /// Resolve the current KV body for `key` under BASE ∪ OVERLAY without
    /// allocating an overlay slot.
    pub(super) fn kv_resolve_current_by_id(
        &self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        key: &[u8],
    ) -> crate::Result<Option<Vec<u8>>> {
        let doc_id = kv_row_identity(key);
        if self.stage_kv_ttl_expired(txn_id, coll_key, &doc_id)? {
            return Ok(None);
        }
        let staged = match self.txn_overlays.get(&txn_id) {
            Some(o) => o
                .get_by_doc_id(coll_key, &doc_id)?
                .map(std::borrow::Cow::into_owned),
            None => None,
        };
        Ok(match staged {
            Some(Staged::Put(body)) => Some(body),
            Some(Staged::Tombstone) => None,
            None if !self.stage_base_visible(txn_id, coll_key) => None,
            None => {
                let now_ms = self.kv_read_now_ms();
                self.kv_engine.get(
                    coll_key.0.as_u64(),
                    coll_key.1.as_u64(),
                    coll_key.2.as_str(),
                    key,
                    now_ms,
                )
            }
        })
    }

    /// Resolve a collision-free overlay slot for a staged KV delete or
    /// predicate mutation of `key`, returning `None` when the key is absent
    /// under BASE ∪ OVERLAY. Also returns the base row's non-zero WAL surrogate
    /// when remapped onto a fresh synthetic slot.
    pub(super) fn resolve_kv_stage_slot(
        &mut self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        key: &[u8],
    ) -> crate::Result<Option<(Surrogate, Option<u32>)>> {
        let doc_id = kv_row_identity(key);
        if self.stage_kv_ttl_expired(txn_id, coll_key, &doc_id)? {
            return Ok(None);
        }
        let base_visible;
        let mut existing_slot = None;
        let staged = match self.txn_overlays.get(&txn_id) {
            Some(o) => {
                base_visible = o.base_visible(coll_key);
                match o.surrogate_for_doc_id(coll_key, &doc_id)? {
                    Some(slot) => {
                        existing_slot = Some(slot);
                        o.get(coll_key, slot)?
                            .map(|value| (slot, value.into_owned()))
                    }
                    None => None,
                }
            }
            None => {
                base_visible = true;
                None
            }
        };
        match staged {
            Some((slot, Staged::Put(_))) => Ok(Some((Surrogate::new(slot), None))),
            Some((_, Staged::Tombstone)) => Ok(None),
            None if !base_visible => Ok(None),
            None => {
                let Some((_, base_s)) = self.kv_engine.get_with_surrogate(
                    coll_key.0.as_u64(),
                    coll_key.1.as_u64(),
                    coll_key.2.as_str(),
                    key,
                    self.kv_read_now_ms(),
                ) else {
                    return Ok(None);
                };
                if let Some(slot) = existing_slot {
                    let wal_surrogate =
                        (base_s.as_u32() != 0 && base_s.0 != slot).then_some(base_s.0);
                    return Ok(Some((Surrogate::new(slot), wal_surrogate)));
                }
                let occupied = if base_s.as_u32() == 0 {
                    true
                } else {
                    self.txn_overlays
                        .get(&txn_id)
                        .map(|o| o.slot_occupied(coll_key, base_s.0))
                        .transpose()?
                        .unwrap_or(false)
                };
                if !occupied {
                    return Ok(Some((base_s, None)));
                }
                let slot = self.txn_overlay_mut(txn_id).allocate_slot(coll_key)?;
                let wal_surrogate = (base_s.as_u32() != 0).then_some(base_s.0);
                Ok(Some((Surrogate::new(slot), wal_surrogate)))
            }
        }
    }
}

#[cfg(test)]
#[path = "stage_kv_ctx_tests.rs"]
mod tests;
