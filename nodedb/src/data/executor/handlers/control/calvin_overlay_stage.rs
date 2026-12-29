// SPDX-License-Identifier: BUSL-1.1

//! Stage a Calvin write plan into the shared per-core `txn_overlays` (and
//! `graph_txn_overlays` / `array_txn_overlays`), keyed by a synthetic `TxnId`
//! (see `calvin_txn_id.rs`).
//!
//! Staging is the producer side for `CalvinResolve`, which reads the overlay
//! the same way `MetaOp::ResolveTxnPart` does for session transactions
//! (`resolve/entry.rs`). The redo record it builds is what the stamped redo
//! entry installs.

use nodedb_physical::physical_plan::{
    ArrayOp, ColumnarOp, CrdtOp, DocumentOp, GraphOp, PhysicalPlan, TimeseriesOp, UpsertValidTime,
    VectorOp,
};
use nodedb_types::RowIdentity;

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::resolve::check_calvin_resolvable;
use crate::data::executor::handlers::transaction::stage_write::{
    StageBalanceDeltaParams, StageBatchInsertParams, StageCtx, StageTimeseriesInsertParams,
};
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

use super::calvin_overlay_cas::{affected_reply, staged_affected};

impl CoreLoop {
    /// Stage one Calvin write plan into the transaction overlay under the
    /// synthetic `txn_id`, reusing the statement-time staging handlers a
    /// session `BEGIN..COMMIT` write uses, and return the handler's reply.
    ///
    /// Staged here: the Document point family (`PointInsert` / `PointPut` /
    /// `PointDelete` / `PointUpdate` / `Upsert`), `BatchInsert`,
    /// `ApplyBalanceDelta`, `Truncate`, KV ops, GRAPH edge/label ops,
    /// `TimeseriesOp::Ingest`, every columnar write, the vector-primary direct
    /// writes, CRDT row writes, and ARRAY cell writes. `MERGE` /
    /// `UPDATE ... FROM` / `INSERT ... SELECT` are resolved into point writes
    /// on the Control Plane before dispatch, so one reaching here is refused.
    ///
    /// The remaining write families stage nothing because resolve serializes
    /// them from the plan node itself: the other vector writes, CRDT deltas,
    /// FTS and spatial writes, timeseries truncates and array flushes.
    ///
    /// `DocumentOp::BulkUpdate` / `BulkDelete` (predicate DML) are staged via
    /// the predicted-surrogate-set primitives in
    /// [`calvin_overlay_stage_bulk`][super::calvin_overlay_stage_bulk] rather
    /// than a live predicate rescan. See that module's docs for the
    /// determinism rationale. Staging runs under the epoch's time anchor, so
    /// every replica stages the same images. Spatial and text writes carry
    /// their absolute post-image on the plan node, stay unstaged, and answer
    /// an empty reply.
    pub(in crate::data::executor) fn stage_calvin_overlay(
        &mut self,
        task: &ExecutionTask,
        txn_id: TxnId,
        tenant_id: TenantId,
        plan: &PhysicalPlan,
    ) -> Result<Vec<u8>, ErrorCode> {
        // A plan the resolve refuses is refused here. Resolve runs after the
        // COMMIT verdict, where a refusal halts the vShard. This refusal is
        // an abort vote instead, and every replica reaches it from the same
        // plan bytes.
        check_calvin_resolvable(plan).map_err(ErrorCode::from)?;
        let tid = tenant_id.as_u64();
        match plan {
            PhysicalPlan::Document(DocumentOp::PointInsert {
                collection,
                document_id,
                value,
                if_absent,
                surrogate,
                rls_write_check,
                valid_time,
                ..
            }) => {
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                let resp =
                    self.stage_point_insert(&ctx, value, *if_absent, rls_write_check, *valid_time);
                Self::stage_result(&resp)
            }
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection,
                document_id,
                value,
                surrogate,
                rls_write_check,
                valid_time,
                expected_version,
                ..
            }) => {
                let resp = if let Some(expected_version) = expected_version {
                    self.stage_point_put_if_version(
                        super::calvin_overlay_cas::PointPutIfVersionParams {
                            task,
                            tid,
                            txn_id,
                            collection: collection.as_str(),
                            document_id: document_id.as_str(),
                            value,
                            surrogate: *surrogate,
                            rls_write_check,
                            valid_time: *valid_time,
                            expected_version: *expected_version,
                        },
                    )
                } else {
                    let ctx = StageCtx::new(
                        task,
                        tid,
                        txn_id,
                        collection.as_str(),
                        RowIdentity::from_user_key(document_id.as_str()),
                        *surrogate,
                    );
                    self.stage_point_put(&ctx, value, rls_write_check, *valid_time)
                };
                Self::stage_result(&resp)
            }

            PhysicalPlan::Document(DocumentOp::PointDelete {
                collection,
                document_id,
                surrogate,
                rls_write_check,
                ..
            }) => {
                let Some(surrogate) = surrogate else {
                    return Self::matched_nothing_reply();
                };
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                let resp = self.stage_point_delete(&ctx, rls_write_check);
                Self::stage_result(&resp)
            }
            PhysicalPlan::Document(DocumentOp::PointUpdate {
                collection,
                document_id,
                surrogate,
                updates,
                rls_write_check,
                declared_primary_key,
                valid_time,
                ..
            }) => {
                let Some(surrogate) = surrogate else {
                    return Self::matched_nothing_reply();
                };
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                let resp = self.stage_point_update(
                    &ctx,
                    updates,
                    rls_write_check,
                    declared_primary_key.as_deref(),
                    *valid_time,
                );
                Self::stage_result(&resp)
            }
            PhysicalPlan::Document(DocumentOp::Upsert {
                collection,
                document_id,
                value,
                on_conflict_updates,
                surrogate,
                rls_write_check,
                valid_time,
                on_conflict_valid_time,
                ..
            }) => {
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                let resp = self.stage_document_upsert(
                    &ctx,
                    value,
                    on_conflict_updates,
                    rls_write_check,
                    UpsertValidTime {
                        row: *valid_time,
                        on_conflict: *on_conflict_valid_time,
                    },
                );
                Self::stage_result(&resp)
            }
            // A page stages each row as its `Upsert` stages, in page order:
            // a key an earlier row staged is read back from the overlay.
            PhysicalPlan::Document(DocumentOp::BatchUpsert {
                collection,
                documents,
                surrogates,
                on_conflict_updates,
                rls_write_check,
                valid_times,
                on_conflict_valid_time,
                ..
            }) => {
                if documents.len() != surrogates.len() || documents.len() != valid_times.len() {
                    return Err(ErrorCode::Internal {
                        detail: format!(
                            "batch upsert into '{}' carries {} documents, {} surrogates and \
                             {} valid intervals",
                            collection.as_str(),
                            documents.len(),
                            surrogates.len(),
                            valid_times.len()
                        ),
                    });
                }
                for (((document_id, value), surrogate), row_valid) in
                    documents.iter().zip(surrogates).zip(valid_times)
                {
                    let ctx = StageCtx::new(
                        task,
                        tid,
                        txn_id,
                        collection.as_str(),
                        RowIdentity::from_user_key(document_id.as_str()),
                        *surrogate,
                    );
                    let resp = self.stage_document_upsert(
                        &ctx,
                        value,
                        on_conflict_updates,
                        rls_write_check,
                        UpsertValidTime {
                            row: *row_valid,
                            on_conflict: *on_conflict_valid_time,
                        },
                    );
                    Self::stage_result(&resp)?;
                }
                affected_reply(documents.len()).map_err(ErrorCode::from)
            }
            PhysicalPlan::Document(
                op @ (DocumentOp::BulkDelete { .. } | DocumentOp::BulkUpdate { .. }),
            ) => self.stage_calvin_bulk_plan(task, tid, txn_id, op),
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                collection,
                documents,
                surrogates,
                if_absent,
                rls_write_check,
                valid_times,
                ..
            }) => {
                let resp = self.stage_document_batch_insert(StageBatchInsertParams {
                    task,
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    documents,
                    surrogates,
                    if_absent: *if_absent,
                    rls_write_check,
                    valid_times,
                });
                Self::stage_result(&resp)
            }
            PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
                collection,
                document_id,
                surrogate,
                column,
                delta,
                join_column,
                join_value,
                declared_primary_key,
            }) => {
                let resp = self.stage_apply_balance_delta(StageBalanceDeltaParams {
                    task,
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    document_id,
                    surrogate: *surrogate,
                    column,
                    delta,
                    join_column,
                    join_value,
                    declared_primary_key: declared_primary_key.as_deref(),
                });
                Self::stage_result(&resp)
            }
            PhysicalPlan::Document(DocumentOp::Truncate { collection, .. }) => {
                let resp = self.stage_collection_truncate(task, tid, txn_id, collection.as_str());
                Self::stage_result(&resp)
            }
            // The Control Plane resolves these into point writes, or proposes
            // them through Raft, before any Calvin dispatch. Staging one would
            // install nothing, so it is refused.
            PhysicalPlan::Document(
                DocumentOp::InsertSelect { .. }
                | DocumentOp::UpdateFromJoin { .. }
                | DocumentOp::Merge { .. }
                | DocumentOp::ResolvedWrite { .. },
            ) => Err(ErrorCode::Internal {
                detail: "a cross-collection or pre-resolved document write reached Calvin \
                          staging; the Control Plane resolves it before dispatch"
                    .into(),
            }),
            PhysicalPlan::Kv(op) => {
                let resp = self.execute_stage_kv(task, tid, txn_id, op);
                Self::stage_result(&resp)
            }
            PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
                collection,
                payload,
                format,
                surrogates,
                rls_write_check,
                ..
            }) => {
                let response = self.stage_timeseries_insert(StageTimeseriesInsertParams {
                    task,
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    payload,
                    format,
                    surrogates,
                    rls_write_check,
                });
                Self::stage_result(&response)
            }
            // Every columnar write stages its post-image the way a session
            // write does, so the transaction's redo carries the rows the
            // install writes: an ON CONFLICT merge and a predicate DML's
            // matched rows are resolved once, here, against the state this
            // position observes.
            PhysicalPlan::Columnar(
                op @ (ColumnarOp::Insert { .. }
                | ColumnarOp::Update { .. }
                | ColumnarOp::Delete { .. }
                | ColumnarOp::ResolvedUpdate { .. }
                | ColumnarOp::ResolvedDelete { .. }
                | ColumnarOp::Truncate { .. }),
            ) => {
                let resp = self.execute_stage_columnar(task, tid, txn_id, op);
                Self::stage_result(&resp)
            }
            PhysicalPlan::Graph(
                op @ (GraphOp::EdgePut { .. }
                | GraphOp::EdgeDelete { .. }
                | GraphOp::EdgePutBatch { .. }
                | GraphOp::EdgeDeleteBatch { .. }
                | GraphOp::SetNodeLabels { .. }
                | GraphOp::RemoveNodeLabels { .. }
                | GraphOp::NodeEdgeGuard { .. }
                | GraphOp::NodePresenceGuard { .. }),
            ) => {
                let resp = self.execute_stage_graph(task, tid, txn_id, op);
                Self::stage_result(&resp)
            }
            PhysicalPlan::Vector(
                op @ (VectorOp::DirectInsert { .. }
                | VectorOp::DirectInsertIfAbsent { .. }
                | VectorOp::DirectUpsert { .. }
                | VectorOp::DirectUpdate { .. }
                | VectorOp::DirectDelete { .. }
                | VectorOp::DirectTruncate { .. }),
            ) => {
                let resp = self.execute_stage_vector(task, tid, txn_id, op);
                Self::stage_result(&resp)
            }
            // A page stages each row as the point write of its intent, in
            // page order: a key an earlier row staged is read back from the
            // overlay.
            PhysicalPlan::Vector(op @ VectorOp::DirectBatchWrite { .. }) => {
                let points = op
                    .direct_batch_point_writes()
                    .ok_or_else(|| ErrorCode::Internal {
                        detail: "a vector page expanded to no point writes".into(),
                    })?;
                let mut affected = 0usize;
                for point in &points {
                    let resp = self.execute_stage_vector(task, tid, txn_id, point);
                    affected += staged_affected(&Self::stage_result(&resp)?)?;
                }
                affected_reply(affected).map_err(ErrorCode::from)
            }
            PhysicalPlan::Crdt(
                op @ (CrdtOp::DocUpsert { .. }
                | CrdtOp::DocDelete { .. }
                | CrdtOp::DocDeleteMany { .. }
                | CrdtOp::DocTruncate { .. }),
            ) => {
                let resp = self.execute_stage_crdt(task, tid, txn_id, op);
                Self::stage_result(&resp)
            }
            PhysicalPlan::Array(op @ (ArrayOp::Put { .. } | ArrayOp::Delete { .. })) => {
                let resp = self.execute_stage_array(task, txn_id, op);
                Self::stage_result(&resp)
            }
            // Document reads and index DDL write no row.
            PhysicalPlan::Document(
                DocumentOp::ResolveWrite(_)
                | DocumentOp::PointGet { .. }
                | DocumentOp::Scan { .. }
                | DocumentOp::RangeScan { .. }
                | DocumentOp::IndexLookup { .. }
                | DocumentOp::IndexedFetch { .. }
                | DocumentOp::EstimateCount { .. }
                | DocumentOp::MaterializeScan { .. }
                | DocumentOp::Register { .. }
                | DocumentOp::RegisterBatch(_)
                | DocumentOp::DropIndex { .. }
                | DocumentOp::BackfillIndex { .. },
            ) => Ok(Vec::new()),
            // Resolve serializes these writes from the plan node, and the
            // rest of these families write nothing.
            PhysicalPlan::Timeseries(_)
            | PhysicalPlan::Columnar(_)
            | PhysicalPlan::Graph(_)
            | PhysicalPlan::Vector(_)
            | PhysicalPlan::Crdt(_)
            | PhysicalPlan::Array(_)
            | PhysicalPlan::Text(_)
            | PhysicalPlan::Spatial(_)
            | PhysicalPlan::Query(_)
            | PhysicalPlan::Meta(_)
            | PhysicalPlan::ClusterArray(_)
            | PhysicalPlan::ClusterEvent(_) => Ok(Vec::new()),
        }
    }

    /// Turn a staging handler's `Response` into its reply, so a staging
    /// failure propagates loudly to the Calvin caller instead of being
    /// silently swallowed.
    /// The reply of a point write whose key is unbound in this database: it
    /// matches no row, so it stages nothing and reports zero rows.
    fn matched_nothing_reply() -> Result<Vec<u8>, ErrorCode> {
        crate::data::executor::response_codec::encode_count("affected", 0).map_err(|e| {
            ErrorCode::Internal {
                detail: format!("calvin overlay staging reply: {e}"),
            }
        })
    }

    fn stage_result(resp: &Response) -> Result<Vec<u8>, ErrorCode> {
        if resp.status == Status::Error {
            return Err(resp.error_code.as_deref().cloned().unwrap_or_else(|| {
                ErrorCode::Internal {
                    detail: "calvin overlay staging failed without an error code".into(),
                }
            }));
        }
        Ok(resp.payload.as_bytes().to_vec())
    }
}
