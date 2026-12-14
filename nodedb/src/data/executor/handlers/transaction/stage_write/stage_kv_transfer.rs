// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for the three remaining multi-key/multi-value KV
//! writes: `FieldSet` (single-key read-modify-write), `Transfer` (atomic
//! two-key fungible balance move), and `TransferItem` (atomic cross-collection
//! non-fungible move).
//!
//! Every handler here resolves BASE ∪ OVERLAY current values via
//! [`CoreLoop::resolve_kv_current`] and computes the new body with the SAME
//! pure function the autocommit `CoreLoop` handlers call
//! (`kv::field_compute::merge_field_updates`, `kv::transfer_compute::
//! compute_transfer`), and threads planner surrogates into the overlay via
//! [`CoreLoop::kv_stage_ctx_resolved`].

use nodedb_physical::physical_plan::{DeclaredColumn, KvOp, UpdateValue};
use nodedb_types::Surrogate;

use super::context::StageCtx;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::declared_body::fit_kv_image;
use crate::data::executor::handlers::kv::field_compute::merge_field_updates;
use crate::data::executor::handlers::kv::transfer_compute::{TransferError, compute_transfer};
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

/// The `(task, tenant, txn)` triple every KV transfer stage handler threads
/// through to build per-key [`StageCtx`]s. Bundled so the multi-key handlers
/// stay within the argument-count bound without an `#[allow]`.
struct StageKvTxn<'a> {
    task: &'a ExecutionTask,
    tid: u64,
    txn_id: TxnId,
}

/// The per-statement inputs of a staged fungible transfer, bundled so the
/// handler stays within the argument-count bound while also carrying the
/// collection's compiled write predicate.
struct StageTransfer<'a> {
    collection: &'a str,
    source_key: &'a [u8],
    dest_key: &'a [u8],
    field: &'a str,
    /// The amount, typed by the field it moves.
    amount: nodedb_physical::physical_plan::TransferAmount,
    debit_surrogate: Surrogate,
    credit_surrogate: Surrogate,
    /// Compiled RLS write predicate for the collection both rows live in.
    rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The declared columns the plan carries.
    declared: &'a [DeclaredColumn],
}

/// The per-statement inputs of a staged cross-collection item move. The two
/// write predicates stay separate because the two collections carry
/// independent policies.
struct StageTransferItem<'a> {
    source_collection: &'a str,
    dest_collection: &'a str,
    item_key: &'a [u8],
    dest_key: &'a [u8],
    dest_surrogate: Surrogate,
    source_rls_write_check: &'a nodedb_types::RlsWriteCheck,
    dest_rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The destination's declared columns the plan carries.
    declared: &'a [DeclaredColumn],
}

impl CoreLoop {
    /// Route `FieldSet` / `Transfer` / `TransferItem` to their staging
    /// handler.
    ///
    /// Caller invariant: `op` must be one of these three variants.
    pub(in crate::data::executor) fn execute_stage_kv_transfer(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &KvOp,
    ) -> Response {
        let cx = StageKvTxn { task, tid, txn_id };
        match op {
            KvOp::FieldSet {
                collection,
                declared_columns,
                key,
                updates,
                surrogate,
                if_present,
                rls_write_check,
                // The Control Plane refuses `RETURNING` inside a transaction
                // before the write is staged, so no row image is projected here.
                returning: _,
                rls_filters: _,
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
                    Ok(ctx) => self.stage_kv_field_set(
                        &ctx,
                        key,
                        updates,
                        *if_present,
                        (rls_write_check, declared),
                    ),
                    Err(e) => self.response_error(task, e),
                }
            }
            KvOp::Transfer {
                collection,
                declared_columns,
                source_key,
                dest_key,
                field,
                amount,
                debit_surrogate,
                credit_surrogate,
                rls_write_check,
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                self.stage_kv_transfer(
                    &cx,
                    StageTransfer {
                        collection: collection.as_str(),
                        source_key,
                        dest_key,
                        field,
                        amount: *amount,
                        debit_surrogate: *debit_surrogate,
                        credit_surrogate: *credit_surrogate,
                        rls_write_check,
                        declared,
                    },
                )
            }
            KvOp::TransferItem {
                source_collection,
                dest_collection,
                declared_columns,
                item_key,
                dest_key,
                surrogate,
                source_rls_write_check,
                dest_rls_write_check,
            } => {
                let declared =
                    match self.kv_op_columns(task, declared_columns, dest_collection.as_str()) {
                        Ok(declared) => declared,
                        Err(refusal) => return refusal,
                    };
                self.stage_kv_transfer_item(
                    &cx,
                    StageTransferItem {
                        source_collection: source_collection.as_str(),
                        dest_collection: dest_collection.as_str(),
                        item_key,
                        dest_key,
                        dest_surrogate: *surrogate,
                        source_rls_write_check,
                        dest_rls_write_check,
                        declared,
                    },
                )
            }
            other => unreachable!(
                "execute_stage_kv_transfer called on an unexpected KvOp; \
                 caller invariant broken: {other:?}"
            ),
        }
    }

    // ── FieldSet: single-key read-modify-write ──────────────────────────

    fn stage_kv_field_set(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        updates: &[(String, UpdateValue)],
        if_present: bool,
        (rls_write_check, declared): super::stage_kv_atomic::ImageRules<'_>,
    ) -> Response {
        let current = match self.resolve_kv_current(ctx, key) {
            Ok(current) => current,
            Err(e) => return self.response_error(ctx.task, e),
        };

        // SQL UPDATE against an absent key is `UPDATE 0`, not a create —
        // mirrors `execute_kv_field_set`'s decision. RETURNING is already
        // refused inside a transaction, so no empty-projection branch here.
        if if_present && current.is_none() {
            return match response_codec::encode_json_as_msgpack(&serde_json::json!({
                "affected": 0,
                "fields_added": 0,
            })) {
                Ok(payload) => self.response_with_payload(ctx.task, payload),
                Err(e) => self.response_error(ctx.task, e),
            };
        }
        let crs = self.crs_context();
        let computed = match merge_field_updates(
            ctx.collection,
            key,
            current.as_deref(),
            updates,
            declared,
            if_present,
            &crs,
        ) {
            Ok(c) => c,
            Err(e) => return self.response_error(ctx.task, e),
        };
        if let Err(e) = self.stage_admit_kv_image(ctx, &computed.new_value, rls_write_check) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.check_kv_constraints(
            ctx.database_id,
            ctx.tid,
            ctx.collection,
            &computed.new_value,
            key,
        ) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) =
            crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, &computed.new_value)
        {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self
            .stage_kv_ttl_side_effect(ctx, 0)
            .and_then(|()| self.stage_put(ctx, computed.new_value))
        {
            return self.response_error(ctx.task, e);
        }
        match response_codec::encode_json_as_msgpack(&serde_json::json!({
            "affected": 1,
            "fields_added": computed.fields_added,
        })) {
            Ok(payload) => self.response_with_payload(ctx.task, payload),
            Err(e) => self.response_error(ctx.task, e),
        }
    }

    // ── Transfer: two-key read-modify-write in one collection ───────────

    fn stage_kv_transfer(&mut self, cx: &StageKvTxn<'_>, params: StageTransfer<'_>) -> Response {
        let StageTransfer {
            collection,
            source_key,
            dest_key,
            field,
            amount,
            debit_surrogate,
            credit_surrogate,
            rls_write_check,
            declared,
        } = params;
        let task = cx.task;
        let source_ctx = match self.kv_stage_ctx_resolved(
            task,
            cx.tid,
            cx.txn_id,
            collection,
            source_key,
            Some(debit_surrogate),
        ) {
            Ok(ctx) => ctx,
            Err(e) => return self.response_error(task, e),
        };
        let source_bytes = match self.resolve_kv_current(&source_ctx, source_key) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return self.response_error(task, ErrorCode::NotFound),
            Err(e) => return self.response_error(task, e),
        };
        let mut dest_ctx = match self.kv_stage_ctx_resolved(
            task,
            cx.tid,
            cx.txn_id,
            collection,
            dest_key,
            Some(credit_surrogate),
        ) {
            Ok(ctx) => ctx,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(e) = self.disambiguate_dest_kv_ctx(
            &source_ctx,
            source_key,
            &mut dest_ctx,
            dest_key,
            credit_surrogate,
        ) {
            return self.response_error(task, e);
        }
        let dest_bytes = match self.resolve_kv_current(&dest_ctx, dest_key) {
            Ok(bytes) => bytes,
            Err(e) => return self.response_error(task, e),
        };

        let computed = match compute_transfer(
            &source_bytes,
            dest_bytes.as_deref(),
            field,
            amount,
            declared,
        ) {
            Ok(c) => c,
            Err(TransferError::Declared(e)) => return self.response_error(task, e),
            Err(TransferError::TypeMismatch(detail)) => {
                return self.response_error(
                    task,
                    ErrorCode::TypeMismatch {
                        collection: collection.to_string(),
                        detail,
                    },
                );
            }
            Err(TransferError::InsufficientBalance { have, need }) => {
                return self.response_error(
                    task,
                    ErrorCode::InsufficientBalance {
                        collection: collection.to_string(),
                        detail: format!("source has {have}, need {need}"),
                    },
                );
            }
        };

        // Decide both post-images (policy, CHECK constraints, row limit)
        // before either stages, so a rejected credit never stages the debit.
        for (ctx, key, value) in [
            (&source_ctx, source_key, computed.new_source.as_slice()),
            (&dest_ctx, dest_key, computed.new_dest.as_slice()),
        ] {
            if let Err(e) = self.stage_admit_and_check_kv_image(ctx, key, value, rls_write_check) {
                return self.response_error(task, e);
            }
            if let Err(e) = crate::engine::kv::KvRowTooLarge::check(collection, key, value) {
                return self.response_error(task, e);
            }
        }

        if let Err(e) = self
            .stage_kv_ttl_side_effect(&source_ctx, 0)
            .and_then(|()| self.stage_put(&source_ctx, computed.new_source))
        {
            return self.response_error(task, e);
        }
        if let Err(e) = self
            .stage_kv_ttl_side_effect(&dest_ctx, 0)
            .and_then(|()| self.stage_put(&dest_ctx, computed.new_dest))
        {
            return self.response_error(task, e);
        }

        let src_str = String::from_utf8_lossy(source_key);
        let dst_str = String::from_utf8_lossy(dest_key);
        match response_codec::encode_json_as_msgpack(&serde_json::json!({
            "source_key": src_str,
            "dest_key": dst_str,
            "field": field,
            "amount": computed.amount.to_json(),
            "source_balance": computed.source_balance_after.to_json(),
            "dest_balance": computed.dest_balance_after.to_json(),
        })) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }

    // ── TransferItem: cross-collection tombstone + put ──────────────────

    fn stage_kv_transfer_item(
        &mut self,
        cx: &StageKvTxn<'_>,
        params: StageTransferItem<'_>,
    ) -> Response {
        let StageTransferItem {
            source_collection,
            dest_collection,
            item_key,
            dest_key,
            dest_surrogate,
            source_rls_write_check,
            dest_rls_write_check,
            declared,
        } = params;
        let task = cx.task;
        let source_ctx = match self.kv_stage_ctx_resolved(
            task,
            cx.tid,
            cx.txn_id,
            source_collection,
            item_key,
            None,
        ) {
            Ok(ctx) => ctx,
            Err(e) => return self.response_error(task, e),
        };
        let item_bytes = match self.resolve_kv_current(&source_ctx, item_key) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return self.response_error(task, ErrorCode::NotFound),
            Err(e) => return self.response_error(task, e),
        };
        let mut dest_ctx = match self.kv_stage_ctx_resolved(
            task,
            cx.tid,
            cx.txn_id,
            dest_collection,
            dest_key,
            Some(dest_surrogate),
        ) {
            Ok(ctx) => ctx,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(e) = self.disambiguate_dest_kv_ctx(
            &source_ctx,
            item_key,
            &mut dest_ctx,
            dest_key,
            dest_surrogate,
        ) {
            return self.response_error(task, e);
        }
        // The row arriving at the destination meets the destination's
        // declared numeric columns.
        let fitted = match fit_kv_image(&item_bytes, declared) {
            Ok(fitted) => fitted,
            Err(e) => return self.response_error(task, e),
        };

        // The row leaving the source and the row arriving at the destination
        // are two images to two independent policies. Both are decided before
        // the source is tombstoned, so a rejected move never removes the row
        // it could not deliver.
        if let Err(e) = self.stage_admit_kv_image(&source_ctx, &item_bytes, source_rls_write_check)
        {
            return self.response_error(task, e);
        }
        let dest_bytes = fitted.unwrap_or(item_bytes);
        if let Err(e) = self.stage_admit_kv_image(&dest_ctx, &dest_bytes, dest_rls_write_check) {
            return self.response_error(task, e);
        }
        if let Err(e) = self.check_kv_constraints(
            dest_ctx.database_id,
            cx.tid,
            dest_collection,
            &dest_bytes,
            dest_key,
        ) {
            return self.response_error(task, e);
        }
        // The arriving row is held to the row limit before the source row is
        // tombstoned.
        if let Err(e) =
            crate::engine::kv::KvRowTooLarge::check(dest_ctx.collection, dest_key, &dest_bytes)
        {
            return self.response_error(task, e);
        }

        if let Err(e) = self
            .stage_kv_ttl_side_effect(&source_ctx, 0)
            .and_then(|()| {
                self.txn_overlay_mut(cx.txn_id).insert_tombstone(
                    source_ctx.coll_key.clone(),
                    source_ctx.surrogate.0,
                    &source_ctx.document_id,
                )
            })
        {
            return self.response_error(task, e);
        }

        if let Err(e) = self
            .stage_kv_ttl_side_effect(&dest_ctx, 0)
            .and_then(|()| self.stage_put(&dest_ctx, dest_bytes))
        {
            return self.response_error(task, e);
        }

        let item_str = String::from_utf8_lossy(item_key);
        let dest_str = String::from_utf8_lossy(dest_key);
        match response_codec::encode_json_as_msgpack(&serde_json::json!({
            "item_key": item_str,
            "dest_key": dest_str,
            "source_collection": source_collection,
            "dest_collection": dest_collection,
        })) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{KvDeclaredColumns, PhysicalPlan, TransferAmount};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Value};

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::transaction::overlay::StagedTtl;
    use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
    use crate::engine::kv::{KvPutParams, current_ms};
    use crate::types::TenantId;

    const TID: u64 = 1;

    fn map_body(bal: i64) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([(
            "bal".to_string(),
            Value::Integer(bal),
        )])))
        .expect("encode map")
    }

    #[test]
    fn field_set_and_transfers_clear_prior_staged_ttls_and_respect_rollback() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let did = DatabaseId::DEFAULT.as_u64();
        let now = current_ms();
        core.epoch_system_ms = Some(now as i64);

        for (c, k, v, s) in [
            ("c", b"k_fs".as_slice(), &map_body(10), 1u32),
            ("c", b"k_src", &map_body(100), 2),
            ("c", b"k_dst", &map_body(20), 3),
            ("c", b"k_item_src", &map_body(1), 4),
            ("dest", b"k_item_dst", &map_body(2), 5),
        ] {
            core.kv_engine
                .put(KvPutParams {
                    database_id: did,
                    tenant_id: TID,
                    collection: c,
                    key: k,
                    value: v,
                    ttl_ms: 0,
                    now_ms: now,
                    surrogate: Surrogate::new(s),
                })
                .expect("seed kv");
        }

        let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "c");
        let dest_coll = QualifiedCollection::new(DatabaseId::DEFAULT, "dest");
        let task = make_default_task();
        let txn_id = TxnId::new(21);

        // Stage Expire on every target first.
        for (c_ref, k) in [
            (&coll, b"k_fs".as_slice()),
            (&coll, b"k_src"),
            (&coll, b"k_dst"),
            (&coll, b"k_item_src"),
            (&dest_coll, b"k_item_dst"),
        ] {
            let exp = KvOp::Expire {
                collection: c_ref.clone(),
                key: k.to_vec(),
                ttl_ms: 60_000,
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            };
            assert_eq!(
                core.execute_stage_kv(&task, TID, txn_id, &exp).status,
                Status::Ok
            );
        }

        let sp = core.txn_overlays.get(&txn_id).unwrap().journal_len();
        let write_plans = vec![
            PhysicalPlan::Kv(KvOp::FieldSet {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_fs".to_vec(),
                updates: vec![(
                    "bal".to_string(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::Integer(42)).unwrap(),
                    ),
                )],
                surrogate: Surrogate::new(1),
                if_present: true,
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
            }),
            PhysicalPlan::Kv(KvOp::Transfer {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                source_key: b"k_src".to_vec(),
                dest_key: b"k_dst".to_vec(),
                field: "bal".to_string(),
                amount: TransferAmount::Float(10.0),
                debit_surrogate: Surrogate::new(2),
                credit_surrogate: Surrogate::new(3),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            }),
            PhysicalPlan::Kv(KvOp::TransferItem {
                source_collection: coll,
                dest_collection: dest_coll,
                declared_columns: KvDeclaredColumns::none(),
                item_key: b"k_item_src".to_vec(),
                dest_key: b"k_item_dst".to_vec(),
                surrogate: Surrogate::new(5),
                source_rls_write_check: RlsWriteCheck::NoPolicyApplies,
                dest_rls_write_check: RlsWriteCheck::NoPolicyApplies,
            }),
        ];

        for plan in &write_plans {
            let PhysicalPlan::Kv(op) = plan else {
                unreachable!();
            };
            let r = core.execute_stage_kv(&task, TID, txn_id, op);
            assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
        }

        let ck_c = (DatabaseId::DEFAULT, TenantId::new(TID), "c".to_string());
        let ck_d = (DatabaseId::DEFAULT, TenantId::new(TID), "dest".to_string());
        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        for (ck, k) in [
            (&ck_c, b"k_fs".as_slice()),
            (&ck_c, b"k_src"),
            (&ck_c, b"k_dst"),
            (&ck_c, b"k_item_src"),
            (&ck_d, b"k_item_dst"),
        ] {
            assert_eq!(
                overlay.get_ttl_by_doc_id(ck, &kv_row_identity(k)).unwrap(),
                Some(StagedTtl::Persist),
                "prior ExpireAt on {k:?} must be cleared to Persist"
            );
        }

        // Rollback to savepoint restores ExpireAt on all 5 keys.
        core.txn_overlay_mut(txn_id).rollback_to(sp).unwrap();
        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        for (ck, k) in [
            (&ck_c, b"k_fs".as_slice()),
            (&ck_c, b"k_src"),
            (&ck_c, b"k_dst"),
            (&ck_c, b"k_item_src"),
            (&ck_d, b"k_item_dst"),
        ] {
            assert!(
                matches!(
                    overlay.get_ttl_by_doc_id(ck, &kv_row_identity(k)).unwrap(),
                    Some(StagedTtl::ExpireAt(_))
                ),
                "rollback must restore ExpireAt on {k:?}"
            );
        }

        // Commit Expire + FieldSet/Transfer/TransferItem end-to-end and verify persistence.
        let mut commit_plans = Vec::new();
        for (c_name, k) in [
            ("c", b"k_fs".as_slice()),
            ("c", b"k_src"),
            ("c", b"k_dst"),
            ("c", b"k_item_src"),
            ("dest", b"k_item_dst"),
        ] {
            commit_plans.push(PhysicalPlan::Kv(KvOp::Expire {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, c_name),
                key: k.to_vec(),
                ttl_ms: 60_000,
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            }));
        }
        commit_plans.extend(write_plans);
        let resp = core.commit_plans_for_test(&task, TID, &commit_plans, 91);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        for (c_name, k) in [
            ("c", b"k_fs".as_slice()),
            ("c", b"k_src"),
            ("c", b"k_dst"),
            ("dest", b"k_item_dst"),
        ] {
            let meta = core.kv_engine.get_ttl_meta(did, TID, c_name, k).unwrap();
            assert!(!meta.has_ttl, "committed key {k:?} must be persistent");
        }
    }
}
