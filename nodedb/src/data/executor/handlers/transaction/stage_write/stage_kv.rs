// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for KV point puts: `Put`, `Insert`,
//! `InsertIfAbsent`. Sibling files stage the rest of the stageable
//! `KvOp`s. A KV row's overlay identity is
//! [`kv_row_identity`] of its raw key, applied symmetrically here and in
//! the read-merge paths.

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{RowIdentity, Surrogate};

use super::context::StageCtx;
use super::stage_kv_predicate::{StageKvPredicateDeleteParams, StageKvPredicateUpdateParams};
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::rls::admit_kv_row;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::handlers::write_match_cut::write_match_cut;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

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
                let ctx = self.kv_stage_ctx(task, tid, txn_id, collection.as_str(), key, *surrogate);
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
                let ctx = self.kv_stage_ctx(task, tid, txn_id, collection.as_str(), key, *surrogate);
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
                let ctx = self.kv_stage_ctx(task, tid, txn_id, collection.as_str(), key, *surrogate);
                self.stage_kv_insert_if_absent(&ctx, key, value, *ttl_ms)
            }
            KvOp::InsertOnConflictUpdate {
                collection,
                declared_columns,
                key,
                value,
                updates,
                ttl_ms,
                surrogate,
                rls_write_check,
                ..
            } => {
                let declared = match self.kv_op_columns(task, declared_columns, collection.as_str())
                {
                    Ok(declared) => declared,
                    Err(refusal) => return refusal,
                };
                let ctx = self.kv_stage_ctx(task, tid, txn_id, collection.as_str(), key, *surrogate);
                self.stage_kv_insert_on_conflict_update(
                    &ctx,
                    key,
                    value,
                    updates,
                    *ttl_ms,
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

    /// Build the shared [`StageCtx`] routing bundle for a KV write, keyed by
    /// [`kv_row_identity`] rather than a document primary key.
    fn kv_stage_ctx<'a>(
        &self,
        task: &'a ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &'a str,
        key: &[u8],
        surrogate: Surrogate,
    ) -> StageCtx<'a> {
        StageCtx::new(
            task,
            tid,
            txn_id,
            collection,
            kv_row_identity(key),
            surrogate,
        )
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
        if let Err(e) = admit_kv_row(
            rls_write_check,
            value,
            key,
            ctx.tid,
            ctx.collection,
            &self.crs_context(),
        ) {
            return self.response_error(ctx.task, e);
        }
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            match self.resolve_kv_current(ctx, key) {
                Ok(Some(existing)) => {
                    if let Err(e) = admit_kv_row(
                        rls_write_check,
                        &existing,
                        key,
                        ctx.tid,
                        ctx.collection,
                        &self.crs_context(),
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
        if let Err(e) = admit_kv_row(
            rls_write_check,
            value,
            key,
            ctx.tid,
            ctx.collection,
            &self.crs_context(),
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

    /// The surrogate a staged write on `key` lands on, or `None` when the
    /// row is absent under BASE ∪ OVERLAY. A row this transaction staged a
    /// put for resolves through the overlay's own doc-id binding; a staged
    /// tombstone or a staged TRUNCATE hides it; otherwise the base engine's
    /// key -> surrogate map decides. Shared by the keyed and predicate
    /// deletes and the predicate update so every KV tombstone or post-image
    /// binds to the row the COMMIT replay will touch.
    pub(super) fn resolve_kv_stage_surrogate(
        &self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        key: &[u8],
    ) -> crate::Result<Option<Surrogate>> {
        let doc_id = kv_row_identity(key);
        let overlay = self.txn_overlays.get(&txn_id);
        // A staged row is found through its doc-id binding, so a staged put
        // resolves to the surrogate that binding names.
        let mut staged = None;
        if let Some(o) = overlay
            && let Some(surrogate) = o.surrogate_for_doc_id(coll_key, &doc_id)?
            && let Some(value) = o.get(coll_key, surrogate)?
        {
            staged = Some((surrogate, value.into_owned()));
        }
        Ok(match staged {
            Some((surrogate, Staged::Put(_))) => Some(Surrogate::new(surrogate)),
            Some((_, Staged::Tombstone)) => None,
            None if !overlay.is_none_or(|o| o.base_visible(coll_key)) => None,
            None => self
                .kv_engine
                .get_with_surrogate(
                    coll_key.0.as_u64(),
                    coll_key.1.as_u64(),
                    coll_key.2.as_str(),
                    key,
                    self.kv_read_now_ms(),
                )
                .map(|(_, s)| s),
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
        let staged = match self.txn_overlays.get(&ctx.txn_id) {
            Some(o) => o
                .get_by_doc_id(&ctx.coll_key, &ctx.document_id)?
                .map(std::borrow::Cow::into_owned),
            None => None,
        };
        Ok(match staged {
            Some(Staged::Put(body)) => Some(body),
            Some(Staged::Tombstone) => None,
            None if !self.stage_base_visible(ctx.txn_id, &ctx.coll_key) => None,
            None => {
                let now_ms = self.kv_read_now_ms();
                self.kv_engine
                    .get(ctx.database_id, ctx.tid, ctx.collection, key, now_ms)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use nodedb_physical::physical_plan::DocumentOp;

    use super::*;
    use crate::bridge::envelope::{
        Admission, ExemptReason, PhysicalPlan, Priority, Request, Status,
    };
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::kv::crud::KvGetParams;
    use crate::data::executor::handlers::transaction::overlay::StagedTtl;
    use crate::data::executor::task::ExecutionTask;
    use crate::types::*;

    /// A minimal read-only `ExecutionTask`; KV staging routes entirely on
    /// the explicit `tid`/`txn_id`/`collection`/`key` args, not `task.plan`.
    fn make_task(txn_id: Option<TxnId>) -> ExecutionTask {
        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
            document_id: "y".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
        });
        let request = Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan,
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: crate::event::EventSource::User,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: Admission::Exempt(ExemptReason::Read),
        };
        ExecutionTask::new(request)
    }

    fn cache_coll_key(tid: u64) -> (DatabaseId, TenantId, String) {
        (DatabaseId::DEFAULT, TenantId::new(tid), "cache".to_string())
    }

    #[test]
    fn stage_put_with_ttl_stages_absolute_expiry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        // Fixed deterministic clock -- the same one `stage_kv_ttl_side_effect`
        // reads (`epoch_system_ms`), never a fresh wall-clock read.
        core.epoch_system_ms = Some(1_000_000);

        let task = make_task(None);
        let txn_id = TxnId::new(1);
        let ctx = core.kv_stage_ctx(&task, 1, txn_id, "cache", b"k1", Surrogate::new(5));

        let resp = core.stage_kv_put(
            &ctx,
            b"k1",
            b"v1",
            30_000,
            &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        );
        assert_eq!(resp.status, Status::Ok);

        assert_eq!(
            core.txn_overlays
                .get(&txn_id)
                .and_then(|o| o.get_ttl(&cache_coll_key(1), 5).unwrap()),
            Some(StagedTtl::ExpireAt(1_030_000)),
            "a Put with ttl_ms > 0 must stage an absolute expiry instant"
        );
    }

    #[test]
    fn stage_put_without_ttl_stages_no_expiry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        core.epoch_system_ms = Some(1_000_000);

        let task = make_task(None);
        let txn_id = TxnId::new(1);
        let ctx = core.kv_stage_ctx(&task, 1, txn_id, "cache", b"k1", Surrogate::new(5));

        let resp = core.stage_kv_put(
            &ctx,
            b"k1",
            b"v1",
            0,
            &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        );
        assert_eq!(resp.status, Status::Ok);

        assert_eq!(
            core.txn_overlays
                .get(&txn_id)
                .and_then(|o| o.get_ttl(&cache_coll_key(1), 5).unwrap()),
            None,
            "ttl_ms == 0 means persistent -- no StagedTtl entry at all"
        );
    }

    #[test]
    fn staged_put_ttl_is_visible_to_a_same_transaction_read() {
        // Read-your-own-writes: a `Put ... WITH ttl` staged this transaction
        // must be visible to a `Get` later in the same transaction, via
        // `execute_kv_get`, not a hand-rolled predicate.
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        // Set expiry far in the past so it's already behind wall-clock,
        // proving the TTL was recorded without sleeping past a real TTL.
        core.epoch_system_ms = Some(1_000);

        let txn_id = TxnId::new(1);
        let stage_task = make_task(None);
        let ctx = core.kv_stage_ctx(&stage_task, 1, txn_id, "cache", b"k1", Surrogate::new(5));
        let put_resp = core.stage_kv_put(
            &ctx,
            b"k1",
            b"v1",
            5_000,
            &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        );
        assert_eq!(put_resp.status, Status::Ok);

        // `txn_id` set so `execute_kv_get` consults the overlay first.
        let read_task = make_task(Some(txn_id));
        let resp = core.execute_kv_get(
            &read_task,
            KvGetParams {
                did: DatabaseId::DEFAULT.as_u64(),
                tid: 1,
                collection: "cache",
                key: b"k1",
                rls_filters: &[],
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            },
        );
        assert_eq!(resp.status, Status::Ok);
        assert!(
            resp.payload.is_empty(),
            "the row's staged TTL (expiry far in the past relative to \
             wall-clock `current_ms()`) must make it read as absent in the \
             SAME transaction that staged the Put -- before the fix, no \
             StagedTtl was ever recorded, so this read would incorrectly \
             return the staged value forever"
        );
    }

    #[test]
    fn staged_put_with_no_ttl_remains_readable_same_transaction() {
        // ttl_ms == 0 must still round-trip the staged value (no StagedTtl
        // entry means "persistent", not "invisible").
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        core.epoch_system_ms = Some(1_000_000);

        let txn_id = TxnId::new(1);
        let stage_task = make_task(None);
        let ctx = core.kv_stage_ctx(&stage_task, 1, txn_id, "cache", b"k1", Surrogate::new(5));
        let put_resp = core.stage_kv_put(
            &ctx,
            b"k1",
            b"v1",
            0,
            &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        );
        assert_eq!(put_resp.status, Status::Ok);

        let read_task = make_task(Some(txn_id));
        let resp = core.execute_kv_get(
            &read_task,
            KvGetParams {
                did: DatabaseId::DEFAULT.as_u64(),
                tid: 1,
                collection: "cache",
                key: b"k1",
                rls_filters: &[],
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            },
        );
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(resp.payload.as_bytes(), b"v1");
    }

    #[test]
    fn staged_put_blocks_owner_takeover_over_base_and_staged_rows() {
        use crate::bridge::scan_filter::{FilterOp, ScanFilter};
        use nodedb_types::{RlsWriteCheck, Value};

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let bob_check = RlsWriteCheck::Predicate(
            zerompk::to_msgpack_vec(&vec![ScanFilter {
                field: "owner".into(),
                op: FilterOp::Eq,
                value: Value::String("bob".into()),
                clauses: Vec::new(),
                expr: None,
            }])
            .expect("predicate"),
        );
        let row = |owner: &str, note: &str| {
            nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([
                ("owner".to_string(), Value::String(owner.into())),
                ("note".to_string(), Value::String(note.into())),
            ])))
            .expect("msgpack")
        };
        let alice_body = row("alice", "orig");
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: DatabaseId::DEFAULT.as_u64(),
                tenant_id: 1,
                collection: "cache",
                key: b"k_alice",
                value: &alice_body,
                ttl_ms: 0,
                now_ms: crate::engine::kv::current_ms(),
                surrogate: Surrogate::new(1),
            })
            .expect("seed alice");

        let txn_id = TxnId::new(9);
        let stage_task = make_task(None);
        let hijack_body = row("bob", "hijacked");
        let ctx_alice = core.kv_stage_ctx(
            &stage_task,
            1,
            txn_id,
            "cache",
            b"k_alice",
            Surrogate::new(1),
        );
        let refused = core.stage_kv_put(&ctx_alice, b"k_alice", &hijack_body, 0, &bob_check);
        assert_eq!(refused.status, Status::Error);
        assert!(matches!(
            refused.error_code.as_deref(),
            Some(crate::bridge::envelope::ErrorCode::RejectedAuthz { .. })
        ));

        // Own key stages and updates cleanly under the same write policy.
        let ctx_bob =
            core.kv_stage_ctx(&stage_task, 1, txn_id, "cache", b"k_bob", Surrogate::new(2));
        let ok = core.stage_kv_put(&ctx_bob, b"k_bob", &hijack_body, 0, &bob_check);
        assert_eq!(ok.status, Status::Ok);

        // A staged row owned by alice also refuses takeover in the same transaction.
        let ctx_staged_alice = core.kv_stage_ctx(
            &stage_task,
            1,
            txn_id,
            "cache",
            b"k_staged_alice",
            Surrogate::new(3),
        );
        let seed_staged = core.stage_kv_put(
            &ctx_staged_alice,
            b"k_staged_alice",
            &alice_body,
            0,
            &RlsWriteCheck::NoPolicyApplies,
        );
        assert_eq!(seed_staged.status, Status::Ok);
        let refused_staged = core.stage_kv_put(
            &ctx_staged_alice,
            b"k_staged_alice",
            &hijack_body,
            0,
            &bob_check,
        );
        assert_eq!(refused_staged.status, Status::Error);
        assert!(matches!(
            refused_staged.error_code.as_deref(),
            Some(crate::bridge::envelope::ErrorCode::RejectedAuthz { .. })
        ));
    }
}
