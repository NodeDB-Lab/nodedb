// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `DocumentOp::BatchInsert` pages dispatched
//! through `MetaOp::StageWrite`.
//!
//! Each row runs the same BASE ∪ OVERLAY validation and encoding as a
//! `PointInsert`, preserving source order and optional `RETURNING` post-images
//! in a single SPSC round trip per page.

use std::collections::HashSet;

use nodedb_physical::physical_plan::{ReturningSpec, ValidTimeBounds, ValidTimeRowMissing};
use nodedb_types::{RlsWriteCheck, RowIdentity, Surrogate};

use super::constraint::StagedStatement;
use super::context::StageCtx;
use super::stage_point_document::{StageInsertRowOptions, StagedInsertRow};
use super::stage_returning::{StageReturning, StagedRowsOf};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::returning_rows::StoredRow;
use crate::data::executor::handlers::unbound_surrogate::refuse_unbound;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

/// Inputs for [`CoreLoop::stage_batch_insert`].
pub(super) struct StageBatchDocumentParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [Surrogate],
    pub if_absent: bool,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub valid_times: &'a [ValidTimeBounds],
}

impl CoreLoop {
    /// Stage every row of a `DocumentOp::BatchInsert` page into
    /// `txn_overlays[txn_id]`.
    pub(super) fn stage_batch_insert(&mut self, params: StageBatchDocumentParams<'_>) -> Response {
        let StageBatchDocumentParams {
            task,
            tid,
            txn_id,
            collection,
            documents,
            surrogates,
            if_absent,
            returning,
            rls_filters,
            rls_write_check,
            valid_times,
        } = params;

        if surrogates.len() != documents.len() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "document batch insert for '{collection}' carries {} documents but {} \
                         surrogates",
                        documents.len(),
                        surrogates.len(),
                    ),
                },
            );
        }
        if valid_times.len() != documents.len() {
            return self.response_error(
                task,
                crate::Error::from(ValidTimeRowMissing {
                    index: valid_times.len().min(documents.len()),
                    carried: valid_times.len(),
                }),
            );
        }
        for surrogate in surrogates {
            if let Some(refusal) = refuse_unbound("document", collection, *surrogate) {
                return self.response_error(task, refusal);
            }
        }

        let returning_spec = returning.map(|spec| StageReturning { spec, rls_filters });
        let retain_body = returning_spec.is_some();
        let database_id = task.request.database_id.as_u64();
        let track_unique = self.unique_config(database_id, tid, collection).is_some();
        let mut written_surrogates: HashSet<u32> = if track_unique {
            HashSet::with_capacity(documents.len())
        } else {
            HashSet::new()
        };
        let mut affected = 0usize;
        let mut stored_rows: Vec<(RowIdentity, Vec<u8>)> = if retain_body {
            Vec::with_capacity(documents.len())
        } else {
            Vec::new()
        };

        for (((document_id, value), surrogate), valid_time) in
            documents.iter().zip(surrogates).zip(valid_times)
        {
            let row_id = RowIdentity::from_user_key(document_id.as_str());
            let ctx = StageCtx::new(task, tid, txn_id, collection, row_id.clone(), *surrogate);
            let opts = StageInsertRowOptions {
                if_absent,
                rls_write_check,
                valid_time: *valid_time,
                retain_body,
                // Check UNIQUE once for the entire page after the loop so a
                // 4,096-row page is O(N) instead of O(N^2).
                check_unique: false,
            };
            match self.stage_point_insert_row(&ctx, value, &opts) {
                Ok(StagedInsertRow::Skipped) => {}
                Ok(StagedInsertRow::Staged(maybe_body)) => {
                    affected += 1;
                    if track_unique {
                        written_surrogates.insert(surrogate.as_u32());
                    }
                    if let Some(body) = maybe_body {
                        stored_rows.push((row_id, body));
                    }
                }
                Err(e) => return self.response_error(task, e),
            }
        }

        if !written_surrogates.is_empty() {
            let coll_key = (
                task.request.database_id,
                task.request.tenant_id,
                collection.to_string(),
            );
            if let Err(e) = self.stage_overlay_unique_post_state(
                &StagedStatement {
                    database_id,
                    tid,
                    txn_id,
                    coll_key: &coll_key,
                },
                &written_surrogates,
            ) {
                return self.response_error(task, e);
            }
        }

        if let Some(spec) = returning_spec {
            let rows: Vec<StoredRow<'_>> = stored_rows
                .iter()
                .map(|(id, body)| (id, body.as_slice()))
                .collect();
            self.staged_returning_response(
                StagedRowsOf {
                    task,
                    database_id: task.request.database_id.as_u64(),
                    tid,
                    collection,
                },
                spec,
                affected as u64,
                &rows,
            )
        } else {
            self.stage_count_response(task, affected)
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{DocumentOp, MetaOp, PhysicalPlan};
    use nodedb_types::{
        DatabaseId, NativeCell, QualifiedCollection, ReturningColumns, ReturningItem,
        ReturningSpec, StorageKey, Surrogate, Value,
    };

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::control::server::shared::sql::staging_predicates::require_affected_count;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::doc_format;
    use crate::data::executor::handlers::transaction::overlay::Staged;
    use crate::data::executor::response_codec::{ReturningRowsReply, StagedReturningReply};

    const TID: u64 = 1;

    fn object(id: &str, n: i64) -> Vec<u8> {
        let mut map = std::collections::HashMap::new();
        map.insert("id".to_string(), Value::String(id.to_string()));
        map.insert("n".to_string(), Value::Integer(n));
        nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode object")
    }

    fn stage_task(plan: PhysicalPlan, txn_id: TxnId) -> ExecutionTask {
        let mut task = make_default_task();
        task.request.tenant_id = crate::types::TenantId::new(TID);
        task.request.database_id = DatabaseId::DEFAULT;
        task.request.txn_id = Some(txn_id);
        task.request.plan = plan;
        task
    }

    fn batch_plan(
        collection: &str,
        rows: &[(&str, i64, u32)],
        if_absent: bool,
        returning: Option<ReturningSpec>,
    ) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            documents: rows
                .iter()
                .map(|(id, n, _)| ((*id).to_string(), object(id, *n)))
                .collect(),
            if_absent,
            surrogates: rows.iter().map(|(_, _, s)| Surrogate::new(*s)).collect(),
            returning,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![ValidTimeBounds::ALL_TIME; rows.len()],
        })
    }

    fn stage_batch(core: &mut CoreLoop, plan: PhysicalPlan, txn_id: TxnId) -> Response {
        let wrapped = PhysicalPlan::Meta(MetaOp::StageWrite {
            plan: Box::new(plan.clone()),
        });
        let task = stage_task(wrapped, txn_id);
        core.execute_stage_write(&task, TID, &plan)
    }

    fn seed_base(core: &mut CoreLoop, collection: &str, id: &str, n: i64, surrogate: u32) {
        let body = doc_format::canonicalize_document_for_storage(&object(id, n));
        core.sparse
            .put(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                collection,
                &StorageKey::for_surrogate(Surrogate::new(surrogate)),
                &body,
                core.bitemporal_ordinal(),
            )
            .expect("seed base row");
    }

    #[test]
    fn stages_batch_into_txn_overlay_and_returns_count() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let txn_id = TxnId::new(10);
        let plan = batch_plan("orders", &[("o1", 1, 11), ("o2", 2, 12)], false, None);

        let resp = stage_batch(&mut core, plan, txn_id);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(
            require_affected_count(resp.payload.as_ref()).expect("affected count"),
            2
        );

        let coll_key = (
            DatabaseId::DEFAULT,
            crate::types::TenantId::new(TID),
            "orders".to_string(),
        );
        let overlay = core.txn_overlays.get(&txn_id).expect("overlay created");
        assert!(matches!(
            overlay.get(&coll_key, 11).expect("read 11").as_deref(),
            Some(Staged::Put(_))
        ));
        assert!(matches!(
            overlay.get(&coll_key, 12).expect("read 12").as_deref(),
            Some(Staged::Put(_))
        ));
    }

    #[test]
    fn returning_projects_staged_rows_in_batch_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let txn_id = TxnId::new(11);
        let returning = Some(ReturningSpec {
            columns: ReturningColumns::Named(vec![
                ReturningItem::Column {
                    name: "id".into(),
                    alias: None,
                },
                ReturningItem::Column {
                    name: "n".into(),
                    alias: None,
                },
            ]),
            precommit: None,
        });
        let plan = batch_plan("orders", &[("b", 20, 21), ("a", 10, 22)], false, returning);

        let resp = stage_batch(&mut core, plan, txn_id);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let reply: StagedReturningReply =
            zerompk::from_msgpack(resp.payload.as_ref()).expect("decode staged returning reply");
        assert_eq!(reply.affected, 2);
        let rows: ReturningRowsReply =
            zerompk::from_msgpack(&reply.rows).expect("decode returning rows payload");
        assert_eq!(rows.columns, vec!["id".to_string(), "n".to_string()]);
        assert_eq!(
            rows.rows,
            vec![
                vec![
                    NativeCell(Value::String("b".into())),
                    NativeCell(Value::Integer(20)),
                ],
                vec![
                    NativeCell(Value::String("a".into())),
                    NativeCell(Value::Integer(10)),
                ],
            ]
        );
    }

    #[test]
    fn duplicate_pk_against_base_or_intra_batch_fails_unless_if_absent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed_base(&mut core, "orders", "o1", 1, 11);

        let base_dup = stage_batch(
            &mut core,
            batch_plan("orders", &[("o1", 2, 11)], false, None),
            TxnId::new(12),
        );
        assert_eq!(base_dup.status, Status::Error);

        let intra_dup = stage_batch(
            &mut core,
            batch_plan("orders", &[("o2", 1, 12), ("o2", 2, 12)], false, None),
            TxnId::new(13),
        );
        assert_eq!(intra_dup.status, Status::Error);

        let skipped = stage_batch(
            &mut core,
            batch_plan("orders", &[("o1", 99, 11), ("o3", 3, 13)], true, None),
            TxnId::new(14),
        );
        assert_eq!(skipped.status, Status::Ok, "{:?}", skipped.error_code);
        assert_eq!(
            require_affected_count(skipped.payload.as_ref()).expect("count"),
            1
        );
    }

    #[test]
    fn validates_vector_lengths_and_bound_surrogates_before_staging() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let txn_id = TxnId::new(15);

        let bad_surrogates = PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            documents: vec![("o1".into(), object("o1", 1))],
            if_absent: false,
            surrogates: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![ValidTimeBounds::ALL_TIME],
        });
        assert_eq!(
            stage_batch(&mut core, bad_surrogates, txn_id).status,
            Status::Error
        );

        let bad_valid_times = PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            documents: vec![("o1".into(), object("o1", 1))],
            if_absent: false,
            surrogates: vec![Surrogate::new(20)],
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_times: Vec::new(),
        });
        assert_eq!(
            stage_batch(&mut core, bad_valid_times, txn_id).status,
            Status::Error
        );

        let unbound = batch_plan("orders", &[("o1", 1, 21), ("o2", 2, 0)], false, None);
        assert_eq!(
            stage_batch(&mut core, unbound, txn_id).status,
            Status::Error
        );
        let coll = (
            DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(TID),
            "orders".to_string(),
        );
        assert!(
            core.txn_overlays
                .get(&txn_id)
                .is_none_or(|ov| ov.get(&coll, 21).expect("overlay get").is_none()),
            "unbound second row refuses before first row enters overlay"
        );
    }
}
