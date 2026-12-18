// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `KvOp::BatchPut`, and the TTL side effect a
//! non-zero `ttl_ms` on `Incr` or `BatchPut` stages.

use nodedb_physical::physical_plan::{DeclaredColumn, KvBatchIntent, KvOp};
use nodedb_types::{RowIdentity, Surrogate};

use super::context::StageCtx;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::batch_plan::{merge_batch_verb, plan_kv_batch};
use crate::data::executor::handlers::kv::rls::admit_kv_batch_rows;
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

/// A `KvOp::BatchPut` a transaction stages.
pub(super) struct StageKvBatch<'a> {
    pub(super) tid: u64,
    pub(super) txn_id: TxnId,
    pub(super) collection: &'a str,
    pub(super) entries: &'a [(Vec<u8>, Vec<u8>)],
    pub(super) surrogates: &'a [Surrogate],
    pub(super) entry_ttls_ms: &'a [u64],
    pub(super) intent: &'a KvBatchIntent,
    pub(super) rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The declared columns the plan carries.
    pub(super) declared: &'a [DeclaredColumn],
}

impl CoreLoop {
    /// Stage a batch put under BASE ∪ OVERLAY, judging each key by the
    /// batch's intent the way `execute_kv_batch_put` judges it. An `Insert`
    /// batch with a stored or repeated key stages nothing.
    pub(super) fn stage_kv_batch_put(
        &mut self,
        task: &ExecutionTask,
        batch: StageKvBatch<'_>,
    ) -> Response {
        let StageKvBatch {
            tid,
            txn_id,
            collection,
            entries,
            surrogates,
            entry_ttls_ms,
            intent,
            rls_write_check,
            declared,
        } = batch;
        let did = task.request.database_id.as_u64();
        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        // Every key is read under BASE ∪ OVERLAY, so a row this transaction
        // staged earlier counts as stored.
        let rows = match plan_kv_batch(
            collection,
            entries,
            intent,
            declared,
            &self.crs_context(),
            |key| self.kv_resolve_current_by_id(txn_id, &coll_key, key),
        ) {
            Ok(rows) => rows,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(e) = admit_kv_batch_rows(
            rls_write_check,
            intent,
            &rows,
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, e);
        }
        // Every row meets the collection's CHECK constraints before any row stages.
        for row in &rows {
            if let Err(e) = self.check_kv_constraints(did, tid, collection, &row.stored, row.key) {
                return self.response_error(task, e);
            }
        }
        // Every row is held to the row limit before the first one stages.
        for row in &rows {
            if let Err(e) =
                crate::engine::kv::KvRowTooLarge::check(collection, row.key, &row.stored)
            {
                return self.response_error(task, e);
            }
        }
        for row in &rows {
            let planner_surrogate = surrogates.get(row.index).copied();
            let entry_ttl_ms = KvOp::batch_entry_ttl_ms(entry_ttls_ms, row.index);
            let staged = self
                .kv_stage_ctx_resolved(task, tid, txn_id, collection, row.key, planner_surrogate)
                .and_then(|ctx| {
                    self.stage_kv_ttl_side_effect(&ctx, entry_ttl_ms)?;
                    self.stage_put(&ctx, row.stored.to_vec())
                });
            if let Err(e) = staged {
                return self.response_error(task, e);
            }
        }
        match intent {
            KvBatchIntent::Merge { .. } => {
                self.response_affected_with_op(task, rows.len() as u64, merge_batch_verb(&rows))
            }
            KvBatchIntent::UpdateIfPresent => self.response_affected(task, rows.len() as u64),
            KvBatchIntent::Put
            | KvBatchIntent::Upsert
            | KvBatchIntent::Insert
            | KvBatchIntent::InsertIfAbsent => {
                match response_codec::encode_count("inserted", rows.len()) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => self.response_error(task, e),
                }
            }
        }
    }

    /// Overwrite any prior staged `ExpireAt` for `(coll_key, surrogate)`
    /// with `StagedTtl::Persist` so a subsequent TTL-clearing write or delete
    /// does not leave a stale expiry in the overlay.
    pub(super) fn clear_kv_staged_ttl(
        &mut self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        surrogate: u32,
        doc_id: &RowIdentity,
    ) -> crate::Result<()> {
        let has_staged_expire = match self.txn_overlays.get(&txn_id) {
            Some(overlay) => matches!(
                overlay.get_ttl(coll_key, surrogate)?,
                Some(StagedTtl::ExpireAt(_))
            ),
            None => false,
        };
        if has_staged_expire {
            return self.txn_overlay_mut(txn_id).set_ttl(
                coll_key.clone(),
                surrogate,
                doc_id,
                StagedTtl::Persist,
            );
        }
        Ok(())
    }

    /// Stage the TTL side-effect a `ttl_ms` on a TTL-replacing KV write
    /// carries, so a same-transaction `GetTtl` and `COMMIT` observe it. When
    /// `ttl_ms == 0`, any prior staged `ExpireAt` is cleared to `Persist`.
    pub(super) fn stage_kv_ttl_side_effect(
        &mut self,
        ctx: &StageCtx<'_>,
        ttl_ms: u64,
    ) -> crate::Result<()> {
        if ttl_ms == 0 {
            return self.clear_kv_staged_ttl(
                ctx.txn_id,
                &ctx.coll_key,
                ctx.surrogate.0,
                &ctx.document_id,
            );
        }
        let now_ms = self.kv_read_now_ms();
        self.txn_overlay_mut(ctx.txn_id).set_ttl(
            ctx.coll_key.clone(),
            ctx.surrogate.0,
            &ctx.document_id,
            StagedTtl::ExpireAt(now_ms.saturating_add(ttl_ms)),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

    use super::*;
    use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::types::*;

    fn make_task() -> ExecutionTask {
        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
            document_id: "y".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        });

        ExecutionTask::new(Request {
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
            txn_id: None,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: Admission::Exempt(ExemptReason::Read),
        })
    }

    #[test]
    fn staged_update_if_present_replies_with_the_affected_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let entries = vec![(b"absent".to_vec(), b"v".to_vec())];
        let surrogates = [Surrogate::new(1)];
        let resp = core.stage_kv_batch_put(
            &task,
            StageKvBatch {
                tid: 1,
                txn_id: TxnId::new(1),
                collection: "cache",
                entries: &entries,
                surrogates: &surrogates,
                entry_ttls_ms: &[],
                intent: &KvBatchIntent::UpdateIfPresent,
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                declared: &[],
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let payload = resp.payload.as_bytes();
        assert!(nodedb_query::msgpack_scan::extract_field(payload, 0, "affected").is_some());
        assert!(nodedb_query::msgpack_scan::extract_field(payload, 0, "inserted").is_none());
    }
}
