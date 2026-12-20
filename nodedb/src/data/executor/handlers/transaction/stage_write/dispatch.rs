// SPDX-License-Identifier: BUSL-1.1

//! `StageWrite` dispatch: route a point-write plan to the matching staging
//! path, compute its real affected-row count, and record it in the overlay.

use nodedb_physical::physical_plan::{ArrayOp, DocumentOp, GraphOp, SpatialOp};
use nodedb_types::RowIdentity;

use super::constraint::OverlayPk;
use super::context::StageCtx;
use super::stage_batch_document::StageBatchDocumentParams;
use super::stage_returning::{StageReturning, StagedImage};
use super::{StageBalanceDeltaParams, StageSpatialInsertParams};
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Execute a `MetaOp::StageWrite` for an in-transaction point write. Only
    /// stageable writes are valid here; anything else is internal.
    pub(in crate::data::executor) fn execute_stage_write(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        plan: &PhysicalPlan,
    ) -> Response {
        let Some(txn_id) = task.request.txn_id else {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "StageWrite dispatched without a txn_id".into(),
                },
            );
        };
        // The overlay tags what a trigger body stages by this request's source.
        self.begin_plan_staging(
            txn_id,
            task.request.event_source,
            task.request.database_id,
            crate::types::TenantId::new(tid),
            plan,
        );

        let doc_op = match plan {
            PhysicalPlan::Document(op) => op,
            PhysicalPlan::Kv(op) => return self.execute_stage_kv(task, tid, txn_id, op),
            PhysicalPlan::Columnar(op) => return self.execute_stage_columnar(task, tid, txn_id, op),
            PhysicalPlan::Spatial(SpatialOp::Insert {
                collection,
                field,
                surrogate,
                geometry,
                provenance: _,
            }) => {
                return self.stage_spatial_insert(StageSpatialInsertParams {
                    task,
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    field,
                    surrogate: *surrogate,
                    geometry,
                });
            }
            PhysicalPlan::Spatial(SpatialOp::Delete {
                collection,
                surrogate,
                field: _,
                provenance: _,
            }) => return self.stage_spatial_delete(task, tid, txn_id, collection.as_str(), *surrogate),
            PhysicalPlan::Spatial(SpatialOp::Scan { .. }) => {
                return self.stage_not_point_write(task);
            }
            PhysicalPlan::Graph(
                op @ (GraphOp::EdgePut { .. }
                | GraphOp::EdgeDelete { .. }
                | GraphOp::EdgePutBatch { .. }
                | GraphOp::EdgeDeleteBatch { .. }
                | GraphOp::SetNodeLabels { .. }
                | GraphOp::RemoveNodeLabels { .. }
                | GraphOp::NodeEdgeGuard { .. }
                | GraphOp::NodePresenceGuard { .. }
                | GraphOp::TruncateEdges { .. }),
            ) => return self.execute_stage_graph(task, tid, txn_id, op),
            PhysicalPlan::Graph(
                GraphOp::Hop { .. }
                | GraphOp::Neighbors { .. }
                | GraphOp::NeighborsMulti { .. }
                | GraphOp::Path { .. }
                | GraphOp::Subgraph { .. }
                | GraphOp::RagFusion { .. }
                | GraphOp::Algo { .. }
                | GraphOp::Match { .. }
                | GraphOp::MatchContinuation { .. }
                | GraphOp::MatchVarLenResume { .. }
                | GraphOp::BspSuperstep(_)
                | GraphOp::WccSuperstep(_)
                | GraphOp::TemporalNeighbors { .. }
                | GraphOp::Stats { .. }
                | GraphOp::NodePresenceRead { .. }
                // Autocommit-then-Raft, never staged in a transaction.
                | GraphOp::ResolveEdgeDelete(_),
            ) => return self.stage_not_point_write(task),
            PhysicalPlan::Vector(op) => return self.execute_stage_vector(task, tid, txn_id, op),
            PhysicalPlan::Timeseries(op) => {
                return self.execute_stage_timeseries(task, tid, txn_id, op);
            }
            PhysicalPlan::Array(op @ (ArrayOp::Put { .. } | ArrayOp::Delete { .. })) => {
                return self.execute_stage_array(task, txn_id, op);
            }
            PhysicalPlan::Array(
                ArrayOp::OpenArray { .. }
                | ArrayOp::Slice { .. }
                | ArrayOp::Aggregate { .. }
                | ArrayOp::Elementwise { .. }
                | ArrayOp::Flush { .. }
                | ArrayOp::Compact { .. }
                | ArrayOp::SurrogateBitmapScan { .. }
                | ArrayOp::DropArray { .. }
                | ArrayOp::RekeyArray { .. }
                | ArrayOp::PurgeArrayDrop { .. },
            ) => return self.stage_not_point_write(task),
            PhysicalPlan::Crdt(op) => return self.execute_stage_crdt(task, tid, txn_id, op),
            // A `ClusterArrayOp::{Put, Delete}` routing wrapper never reaches
            // the Data Plane: the coordinator (Control Plane) fans it out into
            // per-vShard `ArrayOp::{Put, Delete}` tasks, and the cluster
            // fan-out staging lives with that coordinator.
            PhysicalPlan::Text(_)
            | PhysicalPlan::Query(_)
            | PhysicalPlan::Meta(_)
            | PhysicalPlan::ClusterArray(_)
            | PhysicalPlan::ClusterEvent(_) => return self.stage_not_point_write(task),
        };

        // The plan's `document_id` is the row's resolved client identity.
        match doc_op {
            DocumentOp::PointInsert {
                collection,
                document_id,
                value,
                if_absent,
                surrogate,
                returning,
                rls_filters,
                rls_write_check,
                valid_time,
                ..
            } => {
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                self.stage_point_returning(
                    &ctx,
                    StageReturning::of(returning, rls_filters),
                    StagedImage::After,
                    |core, ctx| {
                        core.stage_point_insert(
                            ctx,
                            value,
                            *if_absent,
                            rls_write_check,
                            *valid_time,
                        )
                    },
                )
            }
            DocumentOp::PointPut {
                collection,
                document_id,
                value,
                surrogate,
                returning,
                rls_filters,
                rls_write_check,
                valid_time,
                expected_version,
                ..
            } => {
                if expected_version.is_some() {
                    return self.response_error(
                        task,
                        ErrorCode::Unsupported {
                            detail: "PointPutIfVersion is not supported inside an explicit transaction block"
                                .into(),
                        },
                    );
                }
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                self.stage_point_returning(
                    &ctx,
                    StageReturning::of(returning, rls_filters),
                    StagedImage::After,
                    |core, ctx| core.stage_point_put(ctx, value, rls_write_check, *valid_time),
                )
            }
            DocumentOp::PointDelete {
                collection,
                document_id,
                surrogate,
                rls_write_check,
                returning,
                rls_filters,
                ..
            } => {
                let Some(surrogate) = surrogate else {
                    return self.stage_point_matched_nothing(
                        task,
                        tid,
                        collection.as_str(),
                        StageReturning::of(returning, rls_filters),
                    );
                };
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                self.stage_point_returning(
                    &ctx,
                    StageReturning::of(returning, rls_filters),
                    StagedImage::Before,
                    |core, ctx| core.stage_point_delete(ctx, rls_write_check),
                )
            }
            DocumentOp::PointUpdate {
                collection,
                document_id,
                surrogate,
                updates,
                rls_write_check,
                declared_primary_key,
                returning,
                rls_filters,
                valid_time,
                ..
            } => {
                let Some(surrogate) = surrogate else {
                    return self.stage_point_matched_nothing(
                        task,
                        tid,
                        collection.as_str(),
                        StageReturning::of(returning, rls_filters),
                    );
                };
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                self.stage_point_returning(
                    &ctx,
                    StageReturning::of(returning, rls_filters),
                    StagedImage::After,
                    |core, ctx| {
                        core.stage_point_update(
                            ctx,
                            updates,
                            rls_write_check,
                            declared_primary_key.as_deref(),
                            *valid_time,
                        )
                    },
                )
            }
            // Predicate UPDATE and DELETE, resolved against base ∪ overlay.
            DocumentOp::BulkUpdate { .. } | DocumentOp::BulkDelete { .. } => {
                self.stage_bulk_document_write(task, tid, txn_id, doc_op)
            }

            // `UPSERT INTO`: resolve the current body under base ∪ overlay,
            // mirroring `execute_upsert`. A RETURNING spec projects the row
            // it staged: the merged row on conflict, the inserted one
            // otherwise.
            DocumentOp::Upsert {
                collection,
                document_id,
                value,
                on_conflict_updates,
                surrogate,
                rls_write_check,
                returning,
                rls_filters,
                valid_time,
                on_conflict_valid_time,
                ..
            } => {
                let ctx = StageCtx::new(
                    task,
                    tid,
                    txn_id,
                    collection.as_str(),
                    RowIdentity::from_user_key(document_id.as_str()),
                    *surrogate,
                );
                let upsert_valid = nodedb_physical::physical_plan::UpsertValidTime {
                    row: *valid_time,
                    on_conflict: *on_conflict_valid_time,
                };
                self.stage_point_returning(
                    &ctx,
                    StageReturning::of(returning, rls_filters),
                    StagedImage::After,
                    |core, ctx| {
                        core.stage_document_upsert(
                            ctx,
                            value,
                            on_conflict_updates,
                            rls_write_check,
                            upsert_valid,
                        )
                    },
                )
            }

            DocumentOp::Truncate { collection, .. } => {
                self.stage_collection_truncate(task, tid, txn_id, collection.as_str())
            }

            // A materialized-sum move on this shard's target row: the delta is
            // added to the row under base ∪ overlay and the new row staged.
            DocumentOp::ApplyBalanceDelta {
                collection,
                document_id,
                surrogate,
                column,
                delta,
                join_column,
                join_value,
                declared_primary_key,
            } => self.stage_apply_balance_delta(StageBalanceDeltaParams {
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
            }),

            DocumentOp::BatchInsert {
                collection,
                documents,
                if_absent,
                surrogates,
                returning,
                rls_filters,
                rls_write_check,
                valid_times,
                ..
            } => self.stage_batch_insert(StageBatchDocumentParams {
                task,
                tid,
                txn_id,
                collection: collection.as_str(),
                documents,
                surrogates,
                if_absent: *if_absent,
                returning: returning.as_ref(),
                rls_filters,
                rls_write_check,
                valid_times,
            }),

            DocumentOp::InsertSelect { .. }
            | DocumentOp::ResolveWrite(_)
            | DocumentOp::PointGet { .. }
            | DocumentOp::Scan { .. }
            | DocumentOp::BatchUpsert { .. }
            | DocumentOp::RangeScan { .. }
            | DocumentOp::Register { .. }
            | DocumentOp::RegisterBatch(_)
            | DocumentOp::IndexLookup { .. }
            | DocumentOp::IndexedFetch { .. }
            | DocumentOp::DropIndex { .. }
            | DocumentOp::BackfillIndex { .. }
            | DocumentOp::EstimateCount { .. }
            | DocumentOp::UpdateFromJoin { .. }
            | DocumentOp::Merge { .. }
            | DocumentOp::MaterializeScan { .. }
            // Autocommit-then-Raft by construction: a governed write inside a
            // transaction is decided by the Data Plane gate, never resolved.
            | DocumentOp::ResolvedWrite { .. } => self.stage_not_point_write(task),
        }
    }

    pub(super) fn stage_not_point_write(&self, task: &ExecutionTask) -> Response {
        self.response_error(
            task,
            ErrorCode::Internal {
                detail: "StageWrite is only valid for stageable point-write operations".into(),
            },
        )
    }

    // ── Shared helpers ──
    // The Document point-write staging methods live in `stage_point_document`
    // and call the `pub(super)` helpers below.

    pub(super) fn stage_overlay_pk(&self, ctx: &StageCtx<'_>) -> crate::Result<OverlayPk> {
        let staged = match self.txn_overlays.get(&ctx.txn_id) {
            Some(o) => o.get(&ctx.coll_key, ctx.surrogate.0)?,
            None => None,
        };
        Ok(match staged.as_deref() {
            Some(Staged::Put(_)) => OverlayPk::Present,
            Some(Staged::Tombstone) => OverlayPk::Absent,
            None if !self.stage_base_visible(ctx.txn_id, &ctx.coll_key) => OverlayPk::Absent,
            None => OverlayPk::Unstaged,
        })
    }

    /// Decide one staged row body against the compiled RLS write policy.
    /// Staging must decide here since commit install writes the overlay's
    /// bodies as-is. `body` is the stored form, so decode must resolve the
    /// collection's storage mode — reading a strict Binary Tuple as
    /// MessagePack would yield a columnless document.
    pub(in crate::data::executor) fn stage_admit_write(
        &self,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        body: &[u8],
        identity: &crate::engine::document::store::RowIdentity,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        let schema = self.resolve_strict_schema(database_id, tid, collection);
        crate::data::executor::handlers::rls_write_gate::admit_stored_row(
            rls_write_check,
            crate::data::executor::handlers::rls_write_gate::GatedRow {
                body,
                identity,
                strict_schema: schema.as_ref(),
                identity_column: &self.identity_column(database_id, tid, collection),
            },
            tid,
            collection,
            &self.crs_context(),
        )
    }

    /// Decide one staged KV row body against the compiled RLS write policy.
    /// KV values are always MessagePack/raw bytes, never Binary Tuple, even when
    /// the collection has a declared strict schema for its named primary key.
    pub(in crate::data::executor) fn stage_admit_kv_write(
        &self,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        body: &[u8],
        identity: &crate::engine::document::store::RowIdentity,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        crate::data::executor::handlers::rls_write_gate::admit_stored_row(
            rls_write_check,
            crate::data::executor::handlers::rls_write_gate::GatedRow {
                body,
                identity,
                strict_schema: None,
                identity_column: &self.identity_column(database_id, tid, collection),
            },
            tid,
            collection,
            &self.crs_context(),
        )
    }

    /// Stage a put. Past `[tuning.query] max_txn_overlay_bytes` of hot
    /// entries the overlay spills to the transaction's spill directory.
    pub(super) fn stage_put(&mut self, ctx: &StageCtx<'_>, body: Vec<u8>) -> crate::Result<()> {
        let overlay = self.txn_overlay_mut(ctx.txn_id);
        match ctx.wal_surrogate {
            Some(wal) => overlay.insert_put_with_wal_surrogate(
                ctx.coll_key.clone(),
                ctx.surrogate.0,
                &ctx.document_id,
                body,
                wal.0,
            ),
            None => overlay.insert_put(
                ctx.coll_key.clone(),
                ctx.surrogate.0,
                &ctx.document_id,
                body,
            ),
        }
    }

    pub(super) fn stage_count_response(&self, task: &ExecutionTask, affected: usize) -> Response {
        match response_codec::encode_count("affected", affected) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }
}
