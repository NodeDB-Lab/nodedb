// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for KV point puts: `Put`, `Insert`,
//! `InsertIfAbsent`. Sibling files stage the rest of the stageable
//! `KvOp`s. A KV row's overlay identity is
//! [`kv_row_identity`] of its raw key, applied symmetrically here and in
//! the read-merge paths.

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::RowIdentity;

use super::context::StageCtx;
use super::stage_kv_predicate::{StageKvPredicateDeleteParams, StageKvPredicateUpdateParams};
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::write_match_cut::write_match_cut;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

/// Lowercase-hex encode a raw KV key. [`unhex_key`] is the inverse.
fn hex_key(key: &[u8]) -> String {
    hex::encode(key)
}

/// The overlay identity of a KV row: its raw key, hex encoded, taken
/// verbatim. Every KV staging writer and read-merge reader builds the
/// identity through this one function.
pub(in crate::data::executor) fn kv_row_identity(raw_key: &[u8]) -> RowIdentity {
    RowIdentity::from_user_key(hex_key(raw_key))
}

/// Decode a lowercase-hex KV overlay doc-id back to raw key bytes, the
/// inverse of [`hex_key`]. Returns `None` for malformed hex.
pub(in crate::data::executor) fn unhex_key(s: &str) -> Option<Vec<u8>> {
    hex::decode(s).ok()
}

impl CoreLoop {
    /// Route a stageable `KvOp` to its staging handler. `op` must be one of
    /// the ops `is_stageable_write` accepts — every other `KvOp` is
    /// unreachable here.
    pub(in crate::data::executor) fn execute_stage_kv(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &KvOp,
    ) -> Response {
        if let Some(refusal) =
            crate::data::executor::handlers::kv::unbound::refuse_unbound_kv_write(op)
        {
            return self.response_error(task, refusal);
        }
        if let Err(code) = self.refuse_unnamed_raw_body(task.request.database_id.as_u64(), tid, op)
        {
            return self.response_error(task, code);
        }
        // A staged row body holds its declared numeric columns' values, as an
        // autocommit write does.
        let coerced = match self.coerce_kv_op_bodies(op) {
            Ok(coerced) => coerced,
            Err(e) => return self.response_error(task, e),
        };
        let op = coerced.as_ref().unwrap_or(op);
        match op {
            KvOp::Put {
                collection,
                key,
                value,
                ttl_ms,
                surrogate,
                rls_write_check,
                ..
            } => {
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
                self.stage_kv_put(&ctx, key, value, *ttl_ms, rls_write_check)
            }
            KvOp::Insert {
                collection,
                key,
                value,
                ttl_ms,
                surrogate,
                rls_write_check,
                ..
            } => {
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
                self.stage_kv_insert(&ctx, key, value, *ttl_ms, rls_write_check)
            }
            KvOp::InsertIfAbsent {
                collection,
                key,
                value,
                ttl_ms,
                surrogate,
                ..
            } => {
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
                self.stage_kv_insert_if_absent(&ctx, key, value, *ttl_ms)
            }
            KvOp::InsertOnConflictUpdate {
                collection,
                declared_columns,
                key,
                value,
                updates,
                ttl_ms,
                zero_ttl,
                surrogate,
                rls_write_check,
                ..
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
                self.stage_kv_insert_on_conflict_update(
                    &ctx,
                    key,
                    value,
                    updates,
                    (*ttl_ms, *zero_ttl),
                    (rls_write_check, declared),
                )
            }
            KvOp::Delete {
                collection,
                keys,
                rls_write_check,
                // The Control Plane refuses `RETURNING` inside a transaction
                // before the write is staged, so no row image is projected here.
                returning: _,
                rls_filters: _,
                // A Lite KV push dispatches with no transaction id, so a
                // staged delete never carries sync provenance.
                provenance: _,
            } => self.stage_kv_delete(task, tid, txn_id, collection.as_str(), keys, rls_write_check),
            // Predicate DML staged like Document `BulkUpdate`/`BulkDelete`:
            // the row set resolves against BASE ∪ OVERLAY. Same `RETURNING`
            // treatment as `Delete`.
            // The match reads at the plan's scope: the block's snapshot.
            KvOp::PredicateUpdate {
                collection,
                declared_columns,
                filters,
                updates,
                rls_write_check,
                returning: _,
                rls_filters: _,
                system_time,
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                match write_match_cut(system_time, "a KV predicate UPDATE") {
                    Ok(system_as_of) => {
                        self.stage_kv_predicate_update(StageKvPredicateUpdateParams {
                            task,
                            tid,
                            txn_id,
                            collection: collection.as_str(),
                            filter_bytes: filters,
                            updates,
                            rls_write_check,
                            system_as_of,
                            declared,
                        })
                    }
                    Err(e) => self.response_error(task, e),
                }
            }
            KvOp::PredicateDelete {
                collection,
                filters,
                rls_write_check,
                returning: _,
                rls_filters: _,
                system_time,
                limit,
            } => match write_match_cut(system_time, "a KV predicate DELETE") {
                Ok(system_as_of) => {
                    self.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
                        task,
                        tid,
                        txn_id,
                        collection: collection.as_str(),
                        filter_bytes: filters,
                        rls_write_check,
                        system_as_of,
                        limit: *limit,
                    })
                }
                Err(e) => self.response_error(task, e),
            },
            KvOp::BatchPut { .. }
            | KvOp::Incr { .. }
            | KvOp::IncrFloat { .. }
            | KvOp::Cas { .. }
            | KvOp::GetSet { .. } => self.execute_stage_kv_atomic(task, tid, txn_id, op),
            KvOp::FieldSet { .. } | KvOp::Transfer { .. } | KvOp::TransferItem { .. } => {
                self.execute_stage_kv_transfer(task, tid, txn_id, op)
            }
            KvOp::Expire {
                collection,
                key,
                ttl_ms,
                rls_write_check,
            } => self.execute_stage_kv_expire(
                task,
                super::stage_kv_ttl::StageKvTtlTarget {
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    key,
                    rls_write_check,
                },
                *ttl_ms,
            ),
            KvOp::Persist {
                collection,
                key,
                rls_write_check,
            } => self.execute_stage_kv_persist(
                task,
                super::stage_kv_ttl::StageKvTtlTarget {
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    key,
                    rls_write_check,
                },
            ),
            KvOp::Truncate { collection, .. } => {
                self.stage_collection_truncate(task, tid, txn_id, collection.as_str())
            }
            KvOp::Get { .. }
            | KvOp::Scan { .. }
            | KvOp::BatchGet { .. }
            | KvOp::RegisterIndex { .. }
            | KvOp::DropIndex { .. }
            | KvOp::FieldGet { .. }
            | KvOp::GetTtl { .. }
            | KvOp::RegisterSortedIndex { .. }
            | KvOp::DropSortedIndex { .. }
            | KvOp::SortedIndexRank { .. }
            | KvOp::SortedIndexTopK { .. }
            | KvOp::SortedIndexRange { .. }
            | KvOp::SortedIndexCount { .. }
            | KvOp::SortedIndexScore { .. }
            | KvOp::SortedIndexTxnRead { .. }
            | KvOp::MaterializeScan { .. }
            // Resolve-before-propose is autocommit-only: it decides against
            // committed state and proposes directly, never through staging.
            | KvOp::ResolveWrite(_)
            | KvOp::ResolvedWrite { .. } => self.stage_not_point_write(task),
        }
    }

    // ── Put: upsert, checks incoming and replaced row under RLS ─────────────

    fn stage_kv_put(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        value: &[u8],
        ttl_ms: u64,
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> Response {
        if let Err(e) = self.admit_kv_image(
            rls_write_check,
            value,
            key,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            match self.resolve_kv_current(ctx, key) {
                Ok(Some(existing)) => {
                    if let Err(e) = self.admit_kv_image(
                        rls_write_check,
                        &existing,
                        key,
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
        if let Err(e) =
            self.check_kv_constraints(ctx.database_id, ctx.tid, ctx.collection, value, key)
        {
            return self.response_error(ctx.task, e);
        }
        // A row over the row limit refuses before its TTL or body stages.
        if let Err(e) = crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, value) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self
            .stage_kv_ttl_side_effect(ctx, ttl_ms)
            .and_then(|()| self.stage_put(ctx, value.to_vec()))
        {
            return self.response_error(ctx.task, e);
        }
        self.stage_count_response(ctx.task, 1)
    }

    // ── Insert: BASE ∪ OVERLAY uniqueness, statement-time constraint error ──

    fn stage_kv_insert(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        value: &[u8],
        ttl_ms: u64,
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> Response {
        if let Err(e) = self.admit_kv_image(
            rls_write_check,
            value,
            key,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }
        match self.stage_kv_pk_present(ctx, key) {
            Ok(true) => {
                return self.response_error(
                    ctx.task,
                    crate::data::executor::handlers::kv::crud::kv_duplicate_key(
                        ctx.collection,
                        key,
                    ),
                );
            }
            Ok(false) => {}
            Err(e) => return self.response_error(ctx.task, e),
        }
        if let Err(e) =
            self.check_kv_constraints(ctx.database_id, ctx.tid, ctx.collection, value, key)
        {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, value) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self
            .stage_kv_ttl_side_effect(ctx, ttl_ms)
            .and_then(|()| self.stage_put(ctx, value.to_vec()))
        {
            return self.response_error(ctx.task, e);
        }
        self.stage_count_response(ctx.task, 1)
    }

    // ── InsertIfAbsent: silent no-op on conflict ─────────────────────────────

    fn stage_kv_insert_if_absent(
        &mut self,
        ctx: &StageCtx<'_>,
        key: &[u8],
        value: &[u8],
        ttl_ms: u64,
    ) -> Response {
        match self.stage_kv_pk_present(ctx, key) {
            Ok(true) => return self.stage_count_response(ctx.task, 0),
            Ok(false) => {}
            Err(e) => return self.response_error(ctx.task, e),
        }
        if let Err(e) =
            self.check_kv_constraints(ctx.database_id, ctx.tid, ctx.collection, value, key)
        {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = crate::engine::kv::KvRowTooLarge::check(ctx.collection, key, value) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self
            .stage_kv_ttl_side_effect(ctx, ttl_ms)
            .and_then(|()| self.stage_put(ctx, value.to_vec()))
        {
            return self.response_error(ctx.task, e);
        }
        self.stage_count_response(ctx.task, 1)
    }

    // ── Shared KV constraint / resolution helpers ───────────────────────────

    /// True when `key` is present under base ∪ overlay (mirrors
    /// `stage_pk_present`, but against the KV engine). `pub(super)` so
    /// `stage_kv_ttl.rs` reuses this for `Expire`/`Persist` found checks.
    pub(super) fn stage_kv_pk_present(
        &self,
        ctx: &StageCtx<'_>,
        key: &[u8],
    ) -> crate::Result<bool> {
        if self.stage_kv_ttl_expired(ctx.txn_id, &ctx.coll_key, &ctx.document_id)? {
            return Ok(false);
        }
        Ok(match self.stage_overlay_pk(ctx)? {
            super::constraint::OverlayPk::Present => true,
            super::constraint::OverlayPk::Absent => false,
            super::constraint::OverlayPk::Unstaged => {
                let now_ms = self.kv_read_now_ms();
                self.kv_engine
                    .get(ctx.database_id, ctx.tid, ctx.collection, key, now_ms)
                    .is_some()
            }
        })
    }

    /// Resolve the current value for `key` under base ∪ overlay, preferring
    /// a staged put/tombstone over the base KV engine. `pub(super)` so
    /// `stage_kv_atomic.rs` reuses this instead of re-deriving it.
    pub(super) fn resolve_kv_current(
        &self,
        ctx: &StageCtx<'_>,
        key: &[u8],
    ) -> crate::Result<Option<Vec<u8>>> {
        self.kv_resolve_current_by_id(ctx.txn_id, &ctx.coll_key, key)
    }
}

#[cfg(test)]
#[path = "stage_kv_tests.rs"]
mod tests;
