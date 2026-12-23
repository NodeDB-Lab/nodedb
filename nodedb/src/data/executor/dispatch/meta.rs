// SPDX-License-Identifier: BUSL-1.1

//! Dispatch for MetaOp variants (WAL, snapshots, retention, continuous aggregates).

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::write_set_journal::RootJournalPermit;
use nodedb_physical::physical_plan::MetaOp;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::control::calvin::{CalvinExecCtx, CalvinSnapshot};
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Run `op`. [`Self::dispatch_meta_with_journal`] wraps it.
    pub(super) fn dispatch_meta_op(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        op: &MetaOp,
        permit: Option<RootJournalPermit>,
    ) -> Response {
        match op {
            MetaOp::WalAppend { payload } => self.execute_wal_append(task, payload),

            MetaOp::Cancel { target_request_id } => self.execute_cancel(task, *target_request_id),

            // A committed transaction installs only through its redo record
            // (`ApplyTransactionRedo`). A plan batch carries no
            // record restart replay reads, so an Origin core refuses it.
            MetaOp::TransactionBatch { .. } => self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "a transaction batch installs only through a committed redo record"
                        .into(),
                },
            ),

            MetaOp::CreateSnapshot => self.execute_create_snapshot(task),
            MetaOp::Compact => self.execute_compact(task),
            MetaOp::Checkpoint => self.execute_checkpoint(task),

            MetaOp::RegisterContinuousAggregate { def } => {
                self.continuous_agg_mgr
                    .register(task.request.tenant_id.as_u64(), def.clone());
                tracing::info!(
                    name = def.name,
                    source = def.source,
                    interval = def.bucket_interval,
                    "continuous aggregate registered"
                );
                self.response_ok(task)
            }

            MetaOp::InstallAggregateImage { root, image } => {
                self.execute_cagg_copy_install(task, root, image)
            }

            MetaOp::UnregisterContinuousAggregate { name } => {
                self.continuous_agg_mgr.unregister(
                    task.request.database_id.as_u64(),
                    task.request.tenant_id.as_u64(),
                    name,
                );
                tracing::info!(name, "continuous aggregate unregistered");
                self.response_ok(task)
            }

            MetaOp::ListContinuousAggregates => {
                let infos = self.continuous_agg_mgr.list_aggregates(
                    task.request.database_id.as_u64(),
                    task.request.tenant_id.as_u64(),
                );
                match response_codec::encode_serde(&infos) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => {
                        self.response_error(task, crate::bridge::envelope::ErrorCode::from(e))
                    }
                }
            }

            MetaOp::ContinuousAggregatesRegistered => {
                self.finish_cagg_boot_registration();
                self.response_ok(task)
            }

            // The task loop holds a refresh wait until its cut folds. A wait
            // that reaches dispatch answers from the cut's state now.
            MetaOp::AwaitContinuousAggregateRefresh {
                collection,
                name,
                refresh_id,
            } => self
                .cagg_refresh_answer(task, collection.as_str(), name, *refresh_id)
                .unwrap_or_else(|| {
                    self.response_error(
                        task,
                        crate::Error::ObjectNotInPrerequisiteState {
                            object: format!("continuous aggregate '{name}'"),
                            detail: format!("refresh {refresh_id} has not folded yet"),
                        },
                    )
                }),

            MetaOp::CreateTenantSnapshot {
                tenant_id, arrays, ..
            } => self.execute_create_tenant_snapshot(task, *tenant_id, *arrays),

            MetaOp::RestoreTenantSnapshot {
                tenant_id,
                snapshot,
                replace_mode,
                collections_to_clear,
                group_vshards,
            } => self.execute_restore_tenant_snapshot(
                task,
                *tenant_id,
                snapshot,
                *replace_mode,
                collections_to_clear,
                group_vshards,
            ),

            MetaOp::PurgeDepartedVShards {
                departed,
                resident,
                collections,
            } => self.execute_purge_departed_vshards(task, departed, resident, collections),

            MetaOp::PurgeVersionsBelow {
                horizon,
                batch_units,
                retained,
                mirror_floors,
            } => self.meta_purge_versions_below(
                task,
                *horizon,
                *batch_units,
                retained,
                mirror_floors,
            ),

            MetaOp::KvDueExpiries {
                limit,
                skip_databases,
            } => self.execute_kv_due_expiries(task, *limit, skip_databases),

            MetaOp::ListTenantCollections { tenant_id } => {
                self.execute_list_tenant_collections(task, *tenant_id)
            }

            MetaOp::RefreshGraphCount { hosted_vshards } => {
                self.execute_refresh_graph_count(task, hosted_vshards)
            }

            MetaOp::QueryStorageBytes { led_vshards } => {
                self.execute_query_storage_bytes(task, led_vshards)
            }

            MetaOp::SyncRefuse {
                provenance,
                violation,
                ..
            } => self.execute_sync_refuse(task, provenance, violation),

            MetaOp::ConvertCollection {
                collection,
                target_type,
                schema_json,
                source_storage_mode,
                target_storage_mode,
                generation,
                incarnation,
            } => self.execute_convert_collection(
                task,
                crate::data::executor::handlers::convert::ConvertParams {
                    tid,
                    collection: collection.as_str(),
                    target_type,
                    schema_json,
                    source_storage_mode,
                    target_storage_mode,
                    generation: *generation,
                    incarnation: *incarnation,
                },
            ),

            MetaOp::PurgeTenant {
                tenant_id,
                collections,
                vshards,
            } => self.execute_purge_tenant(task, *tenant_id, collections, vshards),

            MetaOp::UnregisterCollection {
                tenant_id,
                name,
                purge_lsn,
                reclaim_l1_files,
            } => self.execute_unregister_collection(
                task,
                *tenant_id,
                name,
                *purge_lsn,
                *reclaim_l1_files,
            ),

            MetaOp::UnregisterMaterializedView { tenant_id, name } => {
                self.execute_unregister_materialized_view(task, *tenant_id, name)
            }

            MetaOp::QueryCollectionSize { tenant_id, name } => {
                self.execute_query_collection_size(task, *tenant_id, name)
            }

            MetaOp::VerifyHashChain { collection } => {
                self.execute_verify_hash_chain(task, collection.as_str())
            }

            // Retention / purge / continuous-agg / last-value bodies live in
            // `dispatch/meta_retention/`; the arms below are one-line delegations
            // so the Meta match stays exhaustive.
            MetaOp::EnforceTimeseriesRetention {
                collection,
                max_age_ms,
                decided_ms,
                aggregates,
            } => self.meta_enforce_timeseries_retention(
                task,
                collection.as_str(),
                *max_age_ms,
                *decided_ms,
                aggregates,
            ),
            MetaOp::ApplyContinuousAggRetention { decided_ms } => {
                self.meta_apply_continuous_agg_retention(task, *decided_ms)
            }
            MetaOp::QueryAggregateWatermark { aggregate_name } => {
                self.meta_query_aggregate_watermark(task, aggregate_name)
            }
            MetaOp::QueryLastValues {
                collection,
                system_time,
            } => self.meta_query_last_values(task, collection.as_str(), *system_time),
            MetaOp::QueryLastValue {
                collection,
                series_id,
                system_time,
            } => self.meta_query_last_value(task, collection.as_str(), *series_id, *system_time),

            // ALTER ARRAY is a replicated catalog entry; the Control Plane never
            // sends it to a core.
            MetaOp::AlterArray { .. } => self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "ALTER ARRAY runs through the replicated array catalog".into(),
                },
            ),

            op @ (MetaOp::TemporalPurgeEdgeStore { .. }
            | MetaOp::TemporalPurgeDocumentStrict { .. }
            | MetaOp::TemporalPurgeColumnar { .. }
            | MetaOp::TemporalPurgeCrdt { .. }
            | MetaOp::TemporalPurgeArray { .. }) => self.dispatch_temporal_purge(task, op),

            MetaOp::CalvinExecuteStatic {
                epoch,
                position,
                tenant_id,
                plans,
                epoch_system_ms,
                versioned_reads,
                body_plans,
                snapshot_ordinal,
            } => self.execute_calvin_execute_static(
                task,
                CalvinExecCtx {
                    epoch: *epoch,
                    position: *position,
                    epoch_system_ms: *epoch_system_ms,
                },
                tenant_id,
                plans,
                CalvinSnapshot {
                    reads: versioned_reads,
                    ordinal: *snapshot_ordinal,
                },
                body_plans,
            ),

            MetaOp::CalvinStagePart {
                epoch,
                position,
                tenant_id,
                epoch_system_ms,
                plans,
                body_plans,
            } => self.execute_calvin_stage_part(
                task,
                CalvinExecCtx {
                    epoch: *epoch,
                    position: *position,
                    epoch_system_ms: *epoch_system_ms,
                },
                tenant_id,
                plans,
                body_plans,
            ),

            MetaOp::CalvinStageFinish {
                epoch,
                position,
                tenant_id,
                epoch_system_ms,
                versioned_reads,
                snapshot_ordinal,
            } => self.execute_calvin_stage_finish(
                task,
                CalvinExecCtx {
                    epoch: *epoch,
                    position: *position,
                    epoch_system_ms: *epoch_system_ms,
                },
                tenant_id,
                CalvinSnapshot {
                    reads: versioned_reads,
                    ordinal: *snapshot_ordinal,
                },
            ),

            MetaOp::CalvinExecutePassive {
                epoch,
                position,
                tenant_id,
                keys_to_read,
            } => self.execute_calvin_execute_passive(
                task,
                *epoch,
                *position,
                tenant_id,
                keys_to_read,
            ),

            MetaOp::CalvinExecuteActive {
                epoch,
                position,
                tenant_id,
                plans,
                injected_reads,
                epoch_system_ms,
                versioned_reads,
                snapshot_ordinal,
            } => self.execute_calvin_execute_active(
                task,
                CalvinExecCtx {
                    epoch: *epoch,
                    position: *position,
                    epoch_system_ms: *epoch_system_ms,
                },
                tenant_id,
                plans,
                injected_reads,
                CalvinSnapshot {
                    reads: versioned_reads,
                    ordinal: *snapshot_ordinal,
                },
            ),

            // Both forms start the same rebuilds here. A plain REINDEX is
            // held by the core loop's reindex waiter before it reaches this
            // arm, and answered at cutover.
            MetaOp::RebuildIndex {
                collection,
                index_name,
                concurrent: _,
            } => self.execute_rebuild_index(task, tid, collection.as_str(), index_name.as_deref()),

            MetaOp::PutSynonymGroup {
                tenant_id,
                record_json,
            } => self.execute_put_synonym_group(task, *tenant_id, record_json),

            MetaOp::DeleteSynonymGroup { tenant_id, name } => {
                self.execute_delete_synonym_group(task, *tenant_id, name)
            }

            // The set is whole: the core swaps its copy and answers.
            MetaOp::SetCustomCrsSet { set } => {
                self.set_crs_set(std::sync::Arc::new(set.clone()));
                self.response_ok(task)
            }

            MetaOp::CalvinDrop { epoch, position } => {
                self.execute_calvin_drop(task, *epoch, *position)
            }

            // Read one part of a committing transaction's resolved redo. Part
            // 0 resolves it and opens its cursor. Reads the overlay by `&`;
            // never mutates base (the redo record is installed separately).
            MetaOp::ResolveTxnPart {
                txn_id,
                plans,
                part,
                max_part_bytes,
            } => self.execute_resolve_txn_part(
                task,
                tid,
                crate::data::executor::handlers::transaction::resolve::PartRequest {
                    txn_id: *txn_id,
                    part: *part,
                    max_part_bytes: *max_part_bytes,
                },
                plans,
            ),

            // One page of a committed chunked redo's content, read back from
            // this node's WAL for the Control Plane's identity binding and
            // change stream. Nothing is written.
            MetaOp::ReadRedoStreamPage {
                stream,
                section,
                from,
                max_page_bytes,
            } => self.execute_read_redo_stream_page(task, stream, *section, *from, *max_page_bytes),

            // The resolve of `ResolveTxnPart` above, but sourced from Calvin's own
            // staging state (`commit_pending` + the synthetic-`TxnId` overlay)
            // instead of a session transaction's.
            MetaOp::CalvinResolve {
                epoch,
                position,
                part,
                max_part_bytes,
            } => self.execute_calvin_resolve(
                task,
                crate::data::executor::handlers::control::calvin_resolve::CalvinPartRequest {
                    epoch: *epoch,
                    position: *position,
                    part: *part,
                    max_part_bytes: *max_part_bytes,
                },
            ),

            // Install a committed transaction's redo record through the WAL
            // replay arms, on every replica, in Raft log order. A committed
            // Calvin slice also ends its staged state and answers its reply.
            MetaOp::ApplyTransactionRedo {
                redo,
                collections,
                sum_targets,
                origin,
                calvin,
                reads,
                snapshot_ordinal,
                pins,
            } => {
                let committed =
                    crate::data::executor::handlers::transaction::redo_apply::CommittedRedo {
                        redo,
                        collections,
                        sum_targets,
                        pins,
                    };
                match (calvin, snapshot_ordinal) {
                    // A Calvin slice's stage vote validated its snapshot.
                    (Some(install), _) => {
                        self.install_calvin_redo(task, tid, committed, *origin, install, permit)
                    }
                    (None, Some(ordinal)) => self.install_redo_authorized(
                        task,
                        tid,
                        committed,
                        *origin,
                        Some(crate::data::executor::handlers::transaction::redo_apply::RedoSnapshot {
                            reads,
                            ordinal: *ordinal,
                        }),
                        permit,
                    ),
                    (None, None) => self.install_redo_authorized(task, tid, committed, *origin, None, permit),
                }
            }

            // A RESTORE batch installs only inside its Calvin transaction:
            // its resolve appends the batch to the transaction's redo record.
            MetaOp::RestoreRedo(_) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "a RESTORE batch reached the Data Plane outside its Calvin \
                             transaction; only the transaction's resolve installs it"
                        .into(),
                },
            ),

            MetaOp::StageWrite { plan, check_facts } => {
                self.execute_judged_stage_write(task, tid, plan, check_facts)
            }
            MetaOp::StageSourcePage {
                txn_id,
                stage_id,
                source_label,
                join_col,
                page_index,
                rows,
            } => {
                use crate::data::executor::handlers::staged_source::SourcePageInput;
                self.execute_stage_source_page(
                    task,
                    SourcePageInput {
                        txn_id: *txn_id,
                        stage_id: *stage_id,
                        source_label,
                        join_col,
                        page_index: *page_index,
                        rows,
                    },
                )
            }
            MetaOp::ClassifyStagedWrite {
                txn_id,
                stage_id,
                op,
                part,
                max_part_bytes,
                stage_direct,
            } => {
                use crate::data::executor::handlers::staged_source::ClassifyWriteInput;
                self.execute_classify_staged_write(
                    task,
                    tid,
                    ClassifyWriteInput {
                        txn_id: *txn_id,
                        stage_id: *stage_id,
                        op,
                        part: *part,
                        max_part_bytes: *max_part_bytes,
                        stage_direct: *stage_direct,
                    },
                )
            }

            // Release the staging overlay once a transaction resolves (commit
            // or rollback). `HashMap::remove` on an absent key is a no-op, so
            // this is safe even when no overlay was ever populated. The GRAPH
            // overlay is a parallel, independent structure (see
            // `GraphTxnOverlay`) and is dropped in lockstep, as is the ARRAY
            // overlay (`ArrayTxnOverlay`).
            //
            // Columnar engines this transaction auto-created during staging
            // (`stage_columnar_insert` -> `ensure_columnar_engine_schema`) are
            // dropped here too, but ONLY if still empty. On ROLLBACK the
            // staged rows never left the overlay, so the engine's memtable is
            // still empty and gets dropped -- no phantom empty engine survives
            // the rollback. On COMMIT, the redo install has already written
            // the committed rows into the memtable before this dispatches, so
            // the empty-check fails and the engine stays registered with them.
            MetaOp::DropTxnOverlay { txn_id } => {
                // Behaviour-preserving delegation to the shared teardown, which
                // the lease reaper also calls (see `CoreLoop::drop_overlay_entry`).
                match self.drop_overlay_entry(*txn_id) {
                    Ok(_) => self.response_ok(task),
                    Err(e) => self.response_error(task, e),
                }
            }

            // A savepoint mark and its rewind are transaction activity: both
            // refresh the overlay lease.
            MetaOp::MarkSavepoint { txn_id, savepoint } => {
                self.mark_savepoint(*txn_id, *savepoint);
                self.response_ok(task)
            }

            MetaOp::RollbackToSavepoint { txn_id, savepoint } => {
                match self.rollback_to_savepoint(*txn_id, *savepoint) {
                    Ok(()) => self.response_ok(task),
                    Err(e) => self.response_error(task, e),
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "meta_tests.rs"]
mod txn_created_columnar_engine_tests;
