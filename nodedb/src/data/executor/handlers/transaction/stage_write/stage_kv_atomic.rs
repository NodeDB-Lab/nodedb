// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for the KV read-modify-write atomics: `Incr`,
//! `IncrFloat`, `Cas`, `GetSet`, plus `BatchPut`.
//!
//! Split out of `stage_kv.rs` to keep that file under the file-size limit.
//! Every handler here follows the same shape as `stage_kv.rs`'s
//! `InsertOnConflictUpdate` handler: resolve the current value under
//! BASE ∪ OVERLAY via [`CoreLoop::resolve_kv_current`], compute the new value
//! with the SAME pure function the autocommit engine methods call
//! (`nodedb_physical::kv_atomic::compute`) so
//! a staged value and its COMMIT-time durable replay never diverge, then
//! stage the new bytes via [`CoreLoop::stage_put`].
//!
//! `ttl_ms` on `Incr` / `BatchPut` lives outside the value body
//! (`KvEntry.expire_at_ms`), so it is staged separately from the value: when
//! non-zero, it is ALSO recorded in the overlay's KV TTL delta map
//! (`StagedTtl::ExpireAt`, sibling to `Staged`, populated the same way
//! `stage_kv_ttl.rs` stages `EXPIRE`) so a same-transaction `GetTtl` observes
//! it. COMMIT still replays the buffered plan through the real
//! `execute_kv_incr` / `execute_kv_batch_put` path unchanged -- the overlay
//! TTL delta only affects in-transaction reads.
//!
//! `Incr` / `IncrFloat` / `Cas` / `GetSet` / `BatchPut` carry
//! planner-assigned surrogates on their plans. Staging resolves a stable,
//! collision-free overlay slot via [`CoreLoop::kv_stage_ctx_resolved`] (never
//! discarding the planner surrogate: any remapped slot keeps the durable
//! planner surrogate in the overlay so COMMIT resolve writes the exact
//! planned identity into the WAL).

use nodedb_physical::kv_atomic::compute as atomic_compute;
use nodedb_physical::physical_plan::{DeclaredColumn, KvCounterShape, KvOp};

use super::context::StageCtx;
use super::stage_kv_batch::StageKvBatch;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::atomic::incr_float_reply;
use crate::data::executor::handlers::kv::declared_body::fit_kv_image;
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::fitted_counter_f64;
use crate::types::TxnId;

/// The rules a staged atomic image meets: the write policy, and the declared
/// columns the plan carries.
pub(super) type ImageRules<'a> = (&'a nodedb_types::RlsWriteCheck, &'a [DeclaredColumn]);

/// The image a staged KV write stores for the image it computed: fitted to
/// the declared columns the plan carries, the rule the durable apply runs. A
/// value past a declared column is refused here, at statement time.
fn stage_fit_kv_image(image: Vec<u8>, declared: &[DeclaredColumn]) -> crate::Result<Vec<u8>> {
    Ok(fit_kv_image(&image, declared)?.unwrap_or(image))
}

impl CoreLoop {
    /// Route a stageable KV atomic op (`Incr`, `IncrFloat`, `Cas`, `GetSet`,
    /// `BatchPut`) to its staging handler.
    pub(in crate::data::executor) fn execute_stage_kv_atomic(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &KvOp,
    ) -> Response {
        match op {
            KvOp::Incr {
                collection,
                declared_columns,
                key,
                delta,
                ttl_ms,
                surrogate,
                rls_write_check,
                shape,
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                let ctx = match self.kv_stage_ctx_resolved(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    key,
                    Some(*surrogate),
                ) {
                    Ok(ctx) => ctx,
                    Err(e) => return self.response_error(task, e),
                };
                self.stage_kv_incr(
                    &ctx,
                    key,
                    *delta,
                    *ttl_ms,
                    shape,
                    (rls_write_check, declared),
                )
            }
            KvOp::IncrFloat {
                collection,
                declared_columns,
                key,
                delta,
                surrogate,
                rls_write_check,
                shape,
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                match self.kv_stage_ctx_resolved(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    key,
                    Some(*surrogate),
                ) {
                    Ok(ctx) => self.stage_kv_incr_float(
                        &ctx,
                        key,
                        delta,
                        shape,
                        (rls_write_check, declared),
                    ),
                    Err(e) => self.response_error(task, e),
                }
            }
            KvOp::Cas {
                collection,
                declared_columns,
                key,
                expected,
                new_value,
                surrogate,
                rls_write_check,
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                match self.kv_stage_ctx_resolved(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    key,
                    Some(*surrogate),
                ) {
                    Ok(ctx) => self.stage_kv_cas(
                        &ctx,
                        key,
                        expected,
                        new_value,
                        (rls_write_check, declared),
                    ),
                    Err(e) => self.response_error(task, e),
                }
            }
            KvOp::GetSet {
                collection,
                declared_columns,
                key,
                new_value,
                surrogate,
                rls_filters,
                rls_write_check,
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                match self.kv_stage_ctx_resolved(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    key,
                    Some(*surrogate),
                ) {
                    Ok(ctx) => self.stage_kv_getset(
                        &ctx,
                        key,
                        new_value,
                        rls_filters,
                        (rls_write_check, declared),
                    ),
                    Err(e) => self.response_error(task, e),
                }
            }
            // `returning` and its `rls_filters` are ignored inside transactions
            // because row-returning writes are refused before staging.
            KvOp::BatchPut {
                collection,
                declared_columns,
                entries,
                entry_ttls_ms,
                intent,
                surrogates,
                rls_write_check,
                ..
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                self.stage_kv_batch_put(
                    task,
                    StageKvBatch {
                        tid,
                        txn_id,
                        collection: collection.as_str(),
                        entries,
                        surrogates,
                        entry_ttls_ms,
                        intent,
                        rls_write_check,
                        declared,
                    },
                )
            }
            other => unreachable!(
                "execute_stage_kv_atomic called on a non-atomic KvOp; \
                 caller invariant broken: {other:?}"
            ),
        }
    }

    // ── Incr / IncrFloat: read-modify-write, computed via the shared engine
    //    value-computation module so staged == commit-replay ─────────────

    fn stage_kv_incr(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        delta: i64,
        ttl_ms: u64,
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
                if ttl_ms > 0 {
                    if let Err(e) = self.stage_kv_ttl_side_effect(ctx, ttl_ms) {
                        return self.response_error(ctx.task, e);
                    }
                } else if let Err(e) = self.preserve_kv_base_ttl(ctx, key) {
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

    fn stage_kv_incr_float(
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

    // ── Cas: compare BASE ∪ OVERLAY current, stage on match ─────────────

    fn stage_kv_cas(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        expected: &[u8],
        new_value: &[u8],
        (rls_write_check, declared): ImageRules<'_>,
    ) -> Response {
        let current = match self.resolve_kv_current(ctx, key) {
            Ok(current) => current,
            Err(e) => return self.response_error(ctx.task, e),
        };
        let pk_column = self
            .kv_row_shape_of(ctx.database_id, ctx.tid, ctx.collection)
            .declared_pk;
        let (matches, write_bytes) = match atomic_compute::cas_with_pk(
            current.as_deref(),
            expected,
            new_value,
            pk_column.as_deref(),
        ) {
            Ok(outcome) => outcome,
            Err(e) => return self.response_atomic_error(ctx.task, ctx.collection, e.into()),
        };

        if matches {
            let write_bytes = match stage_fit_kv_image(write_bytes, declared) {
                Ok(bytes) => bytes,
                Err(e) => return self.response_error(ctx.task, e),
            };
            if let Err(e) =
                self.stage_admit_and_check_kv_image(ctx, key, &write_bytes, rls_write_check)
            {
                return self.response_error(ctx.task, e);
            }
            if let Err(e) =
                crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, &write_bytes)
            {
                return self.response_error(ctx.task, e);
            }
            if let Err(e) = self.preserve_kv_base_ttl(ctx, key) {
                return self.response_error(ctx.task, e);
            }
            if let Err(e) = self.stage_put(ctx, write_bytes) {
                return self.response_error(ctx.task, e);
            }
        }

        let current_b64 = current
            .as_ref()
            .map(|v| base64::Engine::encode(&base64::engine::general_purpose::STANDARD, v));
        self.kv_atomic_json_response(
            ctx.task,
            &serde_json::json!({
                "success": matches,
                "current_value": current_b64,
            }),
        )
    }

    // ── GetSet: stage new value, return BASE ∪ OVERLAY old value ────────

    fn stage_kv_getset(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        new_value: &[u8],
        rls_filters: &[u8],
        (rls_write_check, declared): ImageRules<'_>,
    ) -> Response {
        let current = match self.resolve_kv_current(ctx, key) {
            Ok(current) => current,
            Err(e) => return self.response_error(ctx.task, e),
        };
        let pk_column = self
            .kv_row_shape_of(ctx.database_id, ctx.tid, ctx.collection)
            .declared_pk;
        let write_bytes = match atomic_compute::getset_with_pk(
            current.as_deref(),
            new_value,
            pk_column.as_deref(),
        ) {
            Ok(bytes) => bytes,
            Err(e) => return self.response_atomic_error(ctx.task, ctx.collection, e.into()),
        };
        let write_bytes = match stage_fit_kv_image(write_bytes, declared) {
            Ok(bytes) => bytes,
            Err(e) => return self.response_error(ctx.task, e),
        };
        if let Err(e) = self.stage_admit_and_check_kv_image(ctx, key, &write_bytes, rls_write_check)
        {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, &write_bytes) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.preserve_kv_base_ttl(ctx, key) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.stage_put(ctx, write_bytes) {
            return self.response_error(ctx.task, e);
        }

        // The old value is a row body, so the read policy decides it here the
        // same way the autocommit handler does: an excluded row comes back
        // absent rather than being disclosed by the write that replaced it.
        let disclosable_old = match &current {
            Some(bytes) => match self.row_passes_rls(bytes, rls_filters) {
                Ok(true) => current.as_deref(),
                Ok(false) => None,
                Err(e) => return self.response_error(ctx.task, e),
            },
            None => None,
        };
        let old_b64 = disclosable_old
            .map(|v| base64::Engine::encode(&base64::engine::general_purpose::STANDARD, v));
        self.kv_atomic_json_response(ctx.task, &serde_json::json!({ "old_value": old_b64 }))
    }

    // ── Shared response / TTL-preservation helpers ────────────────────────

    /// Preserve a live base key's existing `expire_at_ms` when an atomic
    /// write (`Incr` with `ttl_ms == 0`, `IncrFloat`, `Cas`, `GetSet`) runs
    /// before any value or TTL delta was staged for the key.
    fn preserve_kv_base_ttl(&mut self, ctx: &StageCtx<'_>, key: &[u8]) -> crate::Result<()> {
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

    fn kv_atomic_json_response(&self, task: &ExecutionTask, value: &serde_json::Value) -> Response {
        match response_codec::encode_json_as_msgpack(value) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{KvDeclaredColumns, PhysicalPlan};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
    use crate::data::executor::wal_replay::kv_put::KvReplayRecord;
    use crate::engine::kv::{KvPutParams, current_ms};
    use crate::types::{TenantId, TxnId};
    use crate::wal::RedoRecord;

    const TID: u64 = 1;

    fn get_ttl_ms(core: &CoreLoop, txn_id: Option<TxnId>, collection: &str, key: &[u8]) -> i64 {
        let mut req = make_default_task().request;
        req.txn_id = txn_id;
        let task = ExecutionTask::new(req);
        let resp =
            core.execute_kv_get_ttl(&task, DatabaseId::DEFAULT.as_u64(), TID, collection, key);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let v: serde_json::Value =
            nodedb_types::json_from_msgpack(resp.payload.as_bytes()).unwrap();
        v["ttl_ms"].as_i64().unwrap()
    }

    #[test]
    fn atomic_ops_preserve_base_ttl_in_txn_and_across_commit_and_replay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let did = DatabaseId::DEFAULT.as_u64();
        let now = current_ms();
        let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");

        for (i, (k, v)) in [
            (b"k_incr".as_slice(), b"10".as_slice()),
            (b"k_float".as_slice(), b"1.5".as_slice()),
            (b"k_cas".as_slice(), b"old".as_slice()),
            (b"k_getset".as_slice(), b"before".as_slice()),
        ]
        .into_iter()
        .enumerate()
        {
            core.kv_engine
                .put(KvPutParams {
                    database_id: did,
                    tenant_id: TID,
                    collection: "cache",
                    key: k,
                    value: v,
                    ttl_ms: 120_000,
                    now_ms: now,
                    surrogate: Surrogate::new(10 + i as u32),
                })
                .expect("seed kv");
        }
        let expected_expire = now + 120_000;

        let ops = vec![
            PhysicalPlan::Kv(KvOp::Incr {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_incr".to_vec(),
                delta: 5,
                ttl_ms: 0,
                surrogate: Surrogate::new(20),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                shape: KvCounterShape::Raw,
            }),
            PhysicalPlan::Kv(KvOp::IncrFloat {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_float".to_vec(),
                delta: "2.25".to_string(),
                surrogate: Surrogate::new(21),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                shape: KvCounterShape::Raw,
            }),
            PhysicalPlan::Kv(KvOp::Cas {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_cas".to_vec(),
                expected: b"old".to_vec(),
                new_value: b"new".to_vec(),
                surrogate: Surrogate::new(22),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            }),
            PhysicalPlan::Kv(KvOp::GetSet {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_getset".to_vec(),
                new_value: b"after".to_vec(),
                surrogate: Surrogate::new(23),
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            }),
        ];

        let txn_id = TxnId::new(1);
        let stage_task = make_default_task();
        for plan in &ops {
            let PhysicalPlan::Kv(ref kv_op) = *plan else {
                unreachable!();
            };
            let r = core.execute_stage_kv(&stage_task, TID, txn_id, kv_op);
            assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
        }

        let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), "cache".to_string());
        for k in [b"k_incr".as_slice(), b"k_float", b"k_cas", b"k_getset"] {
            assert_eq!(
                core.txn_overlays
                    .get(&txn_id)
                    .unwrap()
                    .get_ttl_by_doc_id(&coll_key, &kv_row_identity(k))
                    .unwrap(),
                Some(StagedTtl::ExpireAt(expected_expire)),
                "overlay must preserve base expire_at_ms for {k:?}"
            );
            assert!(
                get_ttl_ms(&core, Some(txn_id), "cache", k) > 0,
                "same-txn GetTtl must see preserved TTL for {k:?}"
            );
        }

        let redo_resp = core.execute_resolve_txn(&stage_task, TID, txn_id, &ops);
        assert_eq!(redo_resp.status, Status::Ok, "{:?}", redo_resp.error_code);
        let redo_bytes = redo_resp.payload.as_bytes().to_vec();

        // Replay the resolved redo into a fresh CoreLoop and verify preserved expiry survives.
        let replay_dir = tempfile::tempdir().expect("replay tempdir");
        let (mut replay_core, _tx2, _rx2) = make_core_with_dir(replay_dir.path());
        let redo = RedoRecord::from_bytes(&redo_bytes).expect("decode redo");
        let tombstone_set = nodedb_wal::TombstoneSet::new();
        let tombstones = tombstone_set.for_database(did);
        for sub in &redo.ops {
            let applied = replay_core.try_replay_kv_put(
                &KvReplayRecord {
                    payload: &sub.payload,
                    tenant_id: TID,
                    database_id: did,
                    now_ms: now + 10_000,
                    record_lsn: 1,
                },
                &tombstones,
            );
            assert_eq!(applied, Some(1));
        }
        for k in [b"k_incr".as_slice(), b"k_float", b"k_cas", b"k_getset"] {
            let meta = replay_core
                .kv_engine
                .get_ttl_meta(did, TID, "cache", k)
                .expect("replayed key");
            assert!(meta.has_ttl, "replayed key {k:?} must retain TTL");
            assert_eq!(meta.expire_at_ms, expected_expire);
        }

        // Also verify full commit_plans_for_test path preserves expire_at_ms in place.
        let commit_resp = core.commit_plans_for_test(&stage_task, TID, &ops, 50);
        assert_eq!(
            commit_resp.status,
            Status::Ok,
            "{:?}",
            commit_resp.error_code
        );
        for k in [b"k_incr".as_slice(), b"k_float", b"k_cas", b"k_getset"] {
            let meta = core
                .kv_engine
                .get_ttl_meta(did, TID, "cache", k)
                .expect("committed key");
            assert!(meta.has_ttl, "committed key {k:?} must retain TTL");
            assert_eq!(meta.expire_at_ms, expected_expire);
        }
    }

    #[test]
    fn atomic_ops_do_not_resurrect_cleared_or_expired_ttls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let did = DatabaseId::DEFAULT.as_u64();
        let now = 1_000_000u64;
        core.epoch_system_ms = Some(now as i64);
        let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");

        // Live key with base TTL, later deleted in txn before Incr recreates it.
        core.kv_engine
            .put(KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: "cache",
                key: b"k_del_incr",
                value: b"5",
                ttl_ms: 50_000,
                now_ms: now,
                surrogate: Surrogate::new(1),
            })
            .unwrap();
        // Already-expired base key recreated via Cas(expected=b"").
        core.kv_engine
            .put(KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: "cache",
                key: b"k_expired_cas",
                value: b"stale",
                ttl_ms: 500,
                now_ms: now - 1_000,
                surrogate: Surrogate::new(2),
            })
            .unwrap();
        // Live key persisted in txn before GetSet.
        core.kv_engine
            .put(KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: "cache",
                key: b"k_persist_getset",
                value: b"v1",
                ttl_ms: 50_000,
                now_ms: now,
                surrogate: Surrogate::new(3),
            })
            .unwrap();

        let txn_id = TxnId::new(2);
        let task = make_default_task();
        let ops = [
            KvOp::Delete {
                collection: coll.clone(),
                keys: vec![b"k_del_incr".to_vec()],
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                provenance: None,
            },
            KvOp::Incr {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_del_incr".to_vec(),
                delta: 1,
                ttl_ms: 0,
                surrogate: Surrogate::new(4),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                shape: KvCounterShape::Raw,
            },
            KvOp::Cas {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_expired_cas".to_vec(),
                expected: Vec::new(),
                new_value: b"fresh".to_vec(),
                surrogate: Surrogate::new(5),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            KvOp::Persist {
                collection: coll.clone(),
                key: b"k_persist_getset".to_vec(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            KvOp::GetSet {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_persist_getset".to_vec(),
                new_value: b"v2".to_vec(),
                surrogate: Surrogate::new(6),
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
        ];
        for op in &ops {
            let r = core.execute_stage_kv(&task, TID, txn_id, op);
            assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
        }

        let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), "cache".to_string());
        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        assert_eq!(
            overlay
                .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k_del_incr"))
                .unwrap(),
            None
        );
        assert_eq!(
            overlay
                .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k_expired_cas"))
                .unwrap(),
            None
        );
        assert_eq!(
            overlay
                .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k_persist_getset"))
                .unwrap(),
            Some(StagedTtl::Persist)
        );
    }
}
