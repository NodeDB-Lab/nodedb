// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for Document point writes — `PointInsert`,
//! `PointPut`, `PointDelete`, `PointUpdate` — issued inside a `BEGIN..COMMIT`
//! block.
//!
//! Each handler resolves the row against BASE ∪ OVERLAY, raises constraint
//! violations immediately (at the statement, not deferred to COMMIT), computes
//! the real affected-row count, and records the resulting encoded body (or a
//! tombstone) in the per-transaction overlay so a later same-transaction
//! read-modify-write observes it. The write is NOT made durable here —
//! COMMIT resolves the overlay into the transaction's redo record, and the
//! redo install remains the sole durable apply.
//!
//! Split out of `dispatch.rs` (which owns the `MetaOp::StageWrite` routing and
//! the shared `stage_overlay_pk` / `stage_put` / `stage_count_response`
//! helpers these methods call) to keep both files within the source-size
//! limit.

use nodedb_physical::physical_plan::{UpdateValue, ValidTimeBounds, ValidTimeChange};

use super::constraint::StagedStatement;
use super::context::StageCtx;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::unique::evaluate_generated;
use crate::data::executor::handlers::generated;
use crate::engine::document::store::StorageKey;
use crate::types::TenantId;

/// Result of staging a single insert row.
pub(super) enum StagedInsertRow {
    /// Skipped because the primary key already exists and `if_absent` is true.
    Skipped,
    /// Staged into the overlay; carries the stored body when `retain_body` is true.
    Staged(Option<Vec<u8>>),
}

/// Options for [`CoreLoop::stage_point_insert_row`].
pub(super) struct StageInsertRowOptions<'a> {
    pub if_absent: bool,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub valid_time: ValidTimeBounds,
    pub retain_body: bool,
    pub check_unique: bool,
}

impl CoreLoop {
    pub(in crate::data::executor) fn stage_point_insert(
        &mut self,
        ctx: &StageCtx<'_>,
        value: &[u8],
        if_absent: bool,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        valid_time: ValidTimeBounds,
    ) -> Response {
        let opts = StageInsertRowOptions {
            if_absent,
            rls_write_check,
            valid_time,
            retain_body: false,
            check_unique: true,
        };
        match self.stage_point_insert_row(ctx, value, &opts) {
            Ok(StagedInsertRow::Skipped) => self.stage_count_response(ctx.task, 0),
            Ok(StagedInsertRow::Staged(_)) => self.stage_count_response(ctx.task, 1),
            Err(e) => self.response_error(ctx.task, e),
        }
    }

    /// Stage one insert row into `txn_overlays`, evaluating PK, optional
    /// per-row UNIQUE (batch callers defer to one page-wide check),
    /// valid-time bounds, row-image limits, and RLS write policy.
    pub(super) fn stage_point_insert_row(
        &mut self,
        ctx: &StageCtx<'_>,
        value: &[u8],
        opts: &StageInsertRowOptions<'_>,
    ) -> Result<StagedInsertRow, ErrorCode> {
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "document",
            ctx.collection,
            ctx.surrogate,
        ) {
            return Err(refusal);
        }
        let storage_key = StorageKey::for_surrogate(ctx.surrogate);

        let present = self
            .stage_overlay_pk(ctx)
            .and_then(|overlay_pk| self.stage_pk_present(ctx, &storage_key, overlay_pk))?;
        if present {
            if opts.if_absent {
                return Ok(StagedInsertRow::Skipped);
            }
            return Err(crate::Error::RejectedConstraint {
                collection: ctx.collection.to_string(),
                constraint: "unique".to_string(),
                detail: format!(
                    "duplicate key value '{}' violates primary-key uniqueness on '{}'",
                    ctx.document_id, ctx.collection
                ),
            }
            .into());
        }

        if opts.check_unique {
            self.stage_check_unique(ctx, value)?;
        }
        // An inserted row takes its own interval, never one an earlier
        // version of the key held.
        let body = self.stage_encode_and_put(
            ctx,
            value,
            opts.rls_write_check,
            ValidTimeChange::replace_with(opts.valid_time),
            opts.retain_body,
        )?;
        Ok(StagedInsertRow::Staged(body))
    }

    pub(in crate::data::executor) fn stage_point_put(
        &mut self,
        ctx: &StageCtx<'_>,
        value: &[u8],
        rls_write_check: &nodedb_types::RlsWriteCheck,
        valid_time: ValidTimeChange,
    ) -> Response {
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "document",
            ctx.collection,
            ctx.surrogate,
        ) {
            return self.response_error(ctx.task, refusal);
        }
        if crate::data::executor::handlers::rls_write_gate::requires_preimage_check(rls_write_check)
        {
            let storage_key = StorageKey::for_surrogate(ctx.surrogate);
            match self.stage_current_body(ctx) {
                Ok(Some(prior)) => {
                    if let Err(e) = self.stage_admit_write(
                        rls_write_check,
                        &prior,
                        &storage_key.to_identity(),
                        ctx.database_id,
                        ctx.tid,
                        ctx.collection,
                    ) {
                        return self.response_error(ctx.task, e);
                    }
                }
                Ok(None) => {}
                Err(e) => return self.response_error(ctx.task, e),
            }
        }
        // Upsert semantics: no primary-key existence check (overwrite allowed);
        // UNIQUE indexes still apply against a DIFFERENT row.
        if let Err(e) = self.stage_check_unique(ctx, value) {
            return self.response_error(ctx.task, e);
        }
        // The default change keeps an overwritten row's interval.
        self.stage_encode_and_commit(ctx, value, rls_write_check, valid_time)
    }

    pub(in crate::data::executor) fn stage_point_delete(
        &mut self,
        ctx: &StageCtx<'_>,
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> Response {
        // Resolve the row against BASE ∪ OVERLAY first — the same probe the
        // staged INSERT runs. A delete only affects a row that is actually
        // there: the primary key resolves to a surrogate whether or not the row
        // still exists (a surrogate outlives its row so a re-insert keeps it),
        // and an earlier statement in this transaction may already have
        // tombstoned it.
        let storage_key = StorageKey::for_surrogate(ctx.surrogate);
        let present = match self
            .stage_overlay_pk(ctx)
            .and_then(|overlay_pk| self.stage_pk_present(ctx, &storage_key, overlay_pk))
        {
            Ok(p) => p,
            Err(e) => return self.response_error(ctx.task, e),
        };
        if !present {
            return self.stage_count_response(ctx.task, 0);
        }

        // Gate the removal on the collection's write policy, decided against
        // the row as this transaction currently sees it (BASE ∪ OVERLAY) — the
        // only image a delete has, and the one the COMMIT install will remove.
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            let current = match self.stage_current_body(ctx) {
                Ok(body) => body,
                Err(e) => return self.response_error(ctx.task, e),
            };
            if let Some(body) = current
                && let Err(e) = self.stage_admit_write(
                    rls_write_check,
                    &body,
                    &storage_key.to_identity(),
                    ctx.database_id,
                    ctx.tid,
                    ctx.collection,
                )
            {
                return self.response_error(ctx.task, e);
            }
        }

        match self.txn_overlay_mut(ctx.txn_id).insert_tombstone(
            ctx.coll_key.clone(),
            ctx.surrogate.0,
            &ctx.document_id,
        ) {
            Ok(()) => self.stage_count_response(ctx.task, 1),
            Err(e) => self.response_error(ctx.task, e),
        }
    }

    pub(in crate::data::executor) fn stage_point_update(
        &mut self,
        ctx: &StageCtx<'_>,
        updates: &[(String, UpdateValue)],
        rls_write_check: &nodedb_types::RlsWriteCheck,
        declared_primary_key: Option<&str>,
        valid_time: ValidTimeChange,
    ) -> Response {
        let config_key = (
            crate::types::DatabaseId::new(ctx.database_id),
            TenantId::new(ctx.tid),
            ctx.collection.to_string(),
        );
        let storage_key = StorageKey::for_surrogate(ctx.surrogate);

        // Reject direct updates to generated columns (matches the durable
        // path). The rule reads the judged config: a pinned stage judges by
        // its proposer's rules.
        if let Some(config) = self.judged_doc_config(&config_key)
            && let Err(e) =
                generated::check_generated_readonly(updates, &config.enforcement.generated_columns)
        {
            return self.response_error(ctx.task, e);
        }

        // Current body: overlay wins over base; an absent or tombstoned row
        // updates 0 rows.
        let current_bytes = match self.stage_current_body(ctx) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return self.stage_count_response(ctx.task, 0),
            Err(e) => return self.response_error(ctx.task, e),
        };
        // The change resolves over the interval this transaction sees.
        let valid = match self.stage_resolve_valid(ctx, valid_time) {
            Ok(valid) => valid,
            Err(e) => return self.response_error(ctx.task, e),
        };

        let body = match self.stage_apply_update(super::body::StagedUpdateInput {
            database_id: ctx.database_id,
            tid: ctx.tid,
            collection: ctx.collection,
            current_bytes: &current_bytes,
            updates,
            declared_primary_key,
            valid,
        }) {
            Ok(b) => b,
            Err(e) => return self.response_error(ctx.task, e),
        };
        if let Err(e) = self.stage_check_ctx_row_image(ctx, &body) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.stage_check_doc_constraints(
            &body,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.stage_admit_write(
            rls_write_check,
            &current_bytes,
            &storage_key.to_identity(),
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }
        // Gate the staged post-image on the collection's write policy: this is
        // the row the COMMIT install will write, and the assignments and any
        // regenerated columns are already applied to it.
        if let Err(e) = self.stage_admit_write(
            rls_write_check,
            &body,
            &storage_key.to_identity(),
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }
        // UNIQUE holds at the end of each statement, as in PostgreSQL.
        if let Err(e) = self.stage_stored_unique_check(
            &StagedStatement {
                database_id: ctx.database_id,
                tid: ctx.tid,
                txn_id: ctx.txn_id,
                coll_key: &ctx.coll_key,
            },
            &[(ctx.surrogate.0, body.as_slice())],
        ) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.stage_put_valid(ctx, body, valid) {
            return self.response_error(ctx.task, e);
        }
        self.stage_count_response(ctx.task, 1)
    }

    /// Run BASE ∪ OVERLAY UNIQUE checks for an incoming put/insert body.
    /// The UNIQUE set is a verdict, so it reads the judged config. A pinned
    /// stage judges by its proposer's indexes.
    fn stage_check_unique(&self, ctx: &StageCtx<'_>, value: &[u8]) -> crate::Result<()> {
        let Some(config) = self.unique_config(ctx.database_id, ctx.tid, ctx.collection) else {
            return Ok(());
        };
        // An incoming body that will not decode cannot be checked against the
        // UNIQUE indexes at all; skipping the check here would let it stage
        // and commit over a value another row already owns.
        let mut incoming_doc = doc_format::decode_document(value)?;
        evaluate_generated(config, &mut incoming_doc, &self.crs_context())?;
        self.stage_unique_check(ctx, config, &incoming_doc)
    }

    /// Encode `value` as the row the COMMIT install writes, gate it on the
    /// collection's write policy, and stage it with the interval `change`
    /// gives the row.
    fn stage_encode_and_commit(
        &mut self,
        ctx: &StageCtx<'_>,
        value: &[u8],
        rls_write_check: &nodedb_types::RlsWriteCheck,
        change: ValidTimeChange,
    ) -> Response {
        match self.stage_encode_and_put(ctx, value, rls_write_check, change, false) {
            Ok(_) => self.stage_count_response(ctx.task, 1),
            Err(e) => self.response_error(ctx.task, e),
        }
    }

    fn stage_encode_and_put(
        &mut self,
        ctx: &StageCtx<'_>,
        value: &[u8],
        rls_write_check: &nodedb_types::RlsWriteCheck,
        change: ValidTimeChange,
        retain_body: bool,
    ) -> crate::Result<Option<Vec<u8>>> {
        let valid = self.stage_resolve_valid(ctx, change)?;
        let body = self.stage_encode_put_body(
            ctx.database_id,
            ctx.tid,
            ctx.collection,
            ctx.surrogate,
            value,
            valid,
        )?;
        self.stage_check_ctx_row_image(ctx, &body)?;
        self.stage_check_doc_constraints(
            &body,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        )?;
        // The encoded body is the materialized row, defaults and generated
        // columns applied: the image the direct insert's gate decides.
        self.stage_admit_write(
            rls_write_check,
            &body,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        )?;
        let retained = retain_body.then(|| body.clone());
        self.stage_put_valid(ctx, body, valid)?;
        Ok(retained)
    }
}
