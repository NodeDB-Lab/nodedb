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

            MetaOp::StageWrite { plan } => self.execute_stage_write(task, tid, plan),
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
mod txn_created_columnar_engine_tests {
    //! `MetaOp::DropTxnOverlay` must reap a columnar engine that a transaction
    //! auto-created purely via statement-time staging (its rows never left the
    //! per-txn overlay for the engine's memtable) — but ONLY while that engine
    //! is still empty. On ROLLBACK the memtable is empty, so the phantom engine
    //! is dropped; on COMMIT the memtable has already been populated by the
    //! redo install, so the engine (and its rows) survive.
    //!
    //! Observed directly on `CoreLoop::columnar_engines` membership — the field
    //! the fix mutates — because a leaked empty engine is invisible to ordinary
    //! SELECTs (`execute_columnar_scan` returns an empty result identically for
    //! an absent key and a present-but-empty engine).

    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    use nodedb_bridge::buffer::RingBuffer;
    use nodedb_physical::physical_plan::MetaOp;
    use nodedb_types::StorageKey;
    use nodedb_types::Surrogate;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;

    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::handlers::transaction::stage_write::StageColumnarInsertParams;
    use crate::data::executor::task::ExecutionTask;
    use crate::types::{
        DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, TxnId, VShardId,
    };

    const TID: u64 = 1;

    fn make_core() -> (CoreLoop, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("CoreLoop::open");
        (core, dir)
    }

    fn make_task() -> ExecutionTask {
        ExecutionTask::new(Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(TID),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan: PhysicalPlan::Meta(MetaOp::Compact),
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
            admission: crate::bridge::envelope::Admission::Exempt(
                crate::bridge::envelope::ExemptReason::Read,
            ),
        })
    }

    /// Deterministic 2-column schema (`id` Int64 PK, `v` Float64) so the
    /// engine's column order is fixed regardless of row `HashMap` iteration.
    fn schema_bytes() -> Vec<u8> {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Float64),
        ])
        .expect("valid schema");
        zerompk::to_msgpack_vec(&schema).expect("encode schema")
    }

    /// One-row payload `[{"id": id, "v": val}]` in the staging wire shape
    /// `stage_columnar_insert` decodes.
    fn payload(id: i64, val: f64) -> Vec<u8> {
        let mut obj = HashMap::new();
        obj.insert("id".to_string(), Value::Integer(id));
        obj.insert("v".to_string(), Value::Float(val));
        nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(obj)])).expect("encode row")
    }

    /// Drive the real staging path: stage one columnar INSERT into a NEW
    /// collection under `txn_id`. Returns the engine key it auto-registers.
    fn stage_new_collection(
        core: &mut CoreLoop,
        task: &ExecutionTask,
        txn_id: TxnId,
        collection: &str,
    ) -> (DatabaseId, TenantId, String) {
        let sb = schema_bytes();
        let pl = payload(1, 1.0);
        let surrogates = [Surrogate::new(1)];
        let no_policy = nodedb_types::RlsWriteCheck::NoPolicyApplies;
        let resp = core.stage_columnar_insert(StageColumnarInsertParams {
            task,
            tid: TID,
            txn_id,
            collection,
            payload: &pl,
            surrogates: &surrogates,
            schema_bytes: &sb,
            intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            rls_write_check: &no_policy,
        });
        assert_eq!(
            resp.status,
            Status::Ok,
            "staged columnar insert into a new collection must succeed: {:?}",
            resp.error_code
        );
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            collection.to_string(),
        )
    }

    #[test]
    fn rollback_drops_the_empty_txn_created_columnar_engine() {
        let (mut core, _dir) = make_core();
        let task = make_task();
        let txn_id = TxnId::new(42);

        let key = stage_new_collection(&mut core, &task, txn_id, "rolled_back");

        // Staging auto-created the engine and recorded it as txn-created; the
        // staged row lives only in the overlay, so the memtable is empty.
        assert!(
            core.columnar_engines.contains_key(&key),
            "staging must auto-register the columnar engine"
        );
        assert!(
            core.txn_created_columnar_engines
                .get(&txn_id)
                .is_some_and(|s| s.contains(&key)),
            "the newly-created engine must be tracked for this txn"
        );
        assert!(
            core.columnar_engines[&key].memtable().is_empty(),
            "staged rows go to the overlay, not the memtable — memtable stays empty"
        );

        // ROLLBACK path: DropTxnOverlay must reap the still-empty phantom engine.
        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
        assert_eq!(resp.status, Status::Ok);

        // The core assertion. Pre-fix, `columnar_engines` still contains `key`
        // here (DropTxnOverlay only cleared the overlays) — so this FAILS on the
        // pre-fix tree and passes only once the empty engine is dropped.
        assert!(
            !core.columnar_engines.contains_key(&key),
            "a rolled-back txn must NOT leave a phantom empty columnar engine registered"
        );
        assert!(
            !core.txn_created_columnar_engines.contains_key(&txn_id),
            "per-txn created-engine tracking must be cleared on resolution"
        );
    }

    #[test]
    fn rollback_hands_the_empty_engine_to_another_open_txn_that_staged_into_it() {
        let (mut core, _dir) = make_core();
        let task = make_task();
        let creator = TxnId::new(51);
        let heir = TxnId::new(52);

        let key = stage_new_collection(&mut core, &task, creator, "shared_new");
        let same_key = stage_new_collection(&mut core, &task, heir, "shared_new");
        assert_eq!(key, same_key);
        assert!(
            !core
                .txn_created_columnar_engines
                .get(&heir)
                .is_some_and(|s| s.contains(&key)),
            "only the first txn created the engine"
        );

        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: creator });
        assert_eq!(resp.status, Status::Ok);
        assert!(
            core.columnar_engines.contains_key(&key),
            "the engine another open txn staged into must survive the creator's rollback"
        );
        assert!(
            core.txn_created_columnar_engines
                .get(&heir)
                .is_some_and(|s| s.contains(&key)),
            "the heir takes over the cleanup of the engine"
        );
        assert!(!core.txn_created_columnar_engines.contains_key(&creator));

        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: heir });
        assert_eq!(resp.status, Status::Ok);
        assert!(
            !core.columnar_engines.contains_key(&key),
            "the heir's rollback drops the still-empty engine"
        );
        assert!(!core.txn_created_columnar_engines.contains_key(&heir));
    }

    #[test]
    fn commit_keeps_the_populated_txn_created_columnar_engine() {
        let (mut core, _dir) = make_core();
        let task = make_task();
        let txn_id = TxnId::new(7);

        let key = stage_new_collection(&mut core, &task, txn_id, "committed");
        assert!(core.columnar_engines.contains_key(&key));

        // Mimic COMMIT: the redo install writes the committed row into the
        // engine's memtable BEFORE DropTxnOverlay dispatches.
        core.columnar_engines
            .get_mut(&key)
            .expect("engine present")
            .insert(&[Value::Integer(1), Value::Float(1.0)], 1)
            .expect("apply committed row to memtable");
        assert!(
            !core.columnar_engines[&key].memtable().is_empty(),
            "commit replay must populate the memtable"
        );

        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
        assert_eq!(resp.status, Status::Ok);

        // Guards against an over-eager fix that drops every txn-created engine
        // unconditionally: a populated engine must survive COMMIT.
        assert!(
            core.columnar_engines.contains_key(&key),
            "a committed txn's populated columnar engine must stay registered"
        );
        assert!(
            !core.txn_created_columnar_engines.contains_key(&txn_id),
            "per-txn created-engine tracking must be cleared on commit too"
        );
    }

    #[test]
    fn drop_does_not_touch_a_preexisting_engine_staged_into() {
        // An engine that already existed before the txn must never be tracked
        // or dropped, even if a staged insert routes through it.
        let (mut core, _dir) = make_core();
        let task = make_task();
        let txn_id = TxnId::new(9);
        let collection = "preexisting";

        // First txn creates + commits (memtable populated) — the engine is now
        // pre-existing committed state.
        let key = stage_new_collection(&mut core, &task, txn_id, collection);
        core.columnar_engines
            .get_mut(&key)
            .expect("engine present")
            .insert(&[Value::Integer(1), Value::Float(1.0)], 1)
            .expect("apply committed row");
        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
        assert_eq!(resp.status, Status::Ok);
        assert!(core.columnar_engines.contains_key(&key));

        // Second txn stages into the SAME (now pre-existing) collection.
        let txn2 = TxnId::new(10);
        let sb = schema_bytes();
        let pl = payload(2, 2.0);
        let surrogates = [Surrogate::new(2)];
        let no_policy = nodedb_types::RlsWriteCheck::NoPolicyApplies;
        let resp = core.stage_columnar_insert(StageColumnarInsertParams {
            task: &task,
            tid: TID,
            txn_id: txn2,
            collection,
            payload: &pl,
            surrogates: &surrogates,
            schema_bytes: &sb,
            intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            rls_write_check: &no_policy,
        });
        assert_eq!(resp.status, Status::Ok);
        assert!(
            !core
                .txn_created_columnar_engines
                .get(&txn2)
                .is_some_and(|s| s.contains(&key)),
            "a pre-existing engine must NOT be tracked as txn-created"
        );

        // Rolling back the second txn must leave the pre-existing engine alone.
        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: txn2 });
        assert_eq!(resp.status, Status::Ok);
        assert!(
            core.columnar_engines.contains_key(&key),
            "rolling back a staged insert into a pre-existing engine must not drop it"
        );
    }

    #[test]
    fn active_txn_overlays_gauge_tracks_overlay_lifecycle() {
        let (mut core, _dir) = make_core();
        let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
        core.metrics = Some(metrics.clone());
        let txn_id = TxnId::new(99);

        let gauge = || {
            metrics
                .active_txn_overlays
                .load(std::sync::atomic::Ordering::Relaxed)
        };

        // Idle: nothing staged, gauge sits at zero.
        assert_eq!(gauge(), 0, "gauge must start at zero");

        // First materialization of the value/TTL overlay bumps the gauge to 1.
        let _ = core.txn_overlay_mut(txn_id);
        assert_eq!(gauge(), 1, "first overlay creation must bump the gauge");

        // A second access to the SAME transaction's overlay must NOT double-count.
        let _ = core.txn_overlay_mut(txn_id);
        assert_eq!(gauge(), 1, "re-accessing an existing overlay must not bump");

        // The parallel GRAPH overlay for the same txn is a distinct entry: 2.
        let _ = core.graph_txn_overlay_mut(txn_id);
        assert_eq!(gauge(), 2, "the graph overlay is a distinct tracked entry");

        // DropTxnOverlay removes both entries and decrements by the exact count.
        let task = make_task();
        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(
            gauge(),
            0,
            "dropping both overlays must return the gauge to zero"
        );
    }

    // ── Overlay lease GC (reap of abandoned per-txn staging overlays) ────
    //
    // Mirrors the reservation lease-GC pattern: a still-active transaction
    // refreshes its stamp on every write AND every read, so only genuinely
    // abandoned overlays (past `OVERLAY_LEASE_NS`) are reclaimed. Fully
    // deterministic via the logical `OrdinalClock` — no sleeps.

    use crate::data::executor::handlers::transaction::overlay_reap::OVERLAY_LEASE_NS;

    #[test]
    fn reap_reclaims_past_lease_overlay_and_spares_active_one() {
        let (mut core, _dir) = make_core();
        let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
        core.metrics = Some(metrics.clone());
        let task = make_task();
        let gauge = || {
            metrics
                .active_txn_overlays
                .load(std::sync::atomic::Ordering::Relaxed)
        };

        let txn_a = TxnId::new(1001);
        let txn_b = TxnId::new(1002);

        // txn_A: value overlay (+ an auto-created, still-empty columnar engine)
        // plus a parallel graph overlay — all three leaking maps populated.
        let key_a = stage_new_collection(&mut core, &task, txn_a, "reap_a");
        core.graph_txn_overlay_mut(txn_a);
        assert!(core.txn_overlays.contains_key(&txn_a));
        assert!(core.graph_txn_overlays.contains_key(&txn_a));
        assert!(core.txn_created_columnar_engines.contains_key(&txn_a));

        // Freeze txn_A's newest stamp; everything staged after is strictly newer.
        let a_stamp = core.hlc.peek();

        // txn_B stages later, so its stamp is strictly greater than a_stamp.
        let _key_b = stage_new_collection(&mut core, &task, txn_b, "reap_b");
        core.graph_txn_overlay_mut(txn_b);
        assert_eq!(gauge(), 4, "two overlays each for txn_A and txn_B");

        // Advance the clock so the threshold (peek - LEASE) lands strictly above
        // txn_A's stamp but at-or-below txn_B's: a_stamp < threshold <= b_stamp.
        core.hlc.update_from_remote(a_stamp + OVERLAY_LEASE_NS + 1);

        core.reap_expired_overlays();

        // txn_A is past-lease: all three maps cleared, its empty auto-created
        // engine dropped, gauge decremented by its two overlays.
        assert!(
            !core.txn_overlays.contains_key(&txn_a),
            "past-lease txn_A value overlay must be reaped"
        );
        assert!(
            !core.graph_txn_overlays.contains_key(&txn_a),
            "past-lease txn_A graph overlay must be reaped"
        );
        assert!(
            !core.txn_created_columnar_engines.contains_key(&txn_a),
            "past-lease txn_A columnar tracking must be reaped"
        );
        assert!(
            !core.columnar_engines.contains_key(&key_a),
            "txn_A's still-empty auto-created engine must be dropped on reap"
        );
        assert_eq!(gauge(), 2, "gauge decremented by txn_A's two overlays");

        // txn_B is still active (stamp above threshold): spared entirely — the
        // active-txn-not-reaped safety half.
        assert!(
            core.txn_overlays.contains_key(&txn_b),
            "active txn_B value overlay must survive"
        );
        assert!(
            core.graph_txn_overlays.contains_key(&txn_b),
            "active txn_B graph overlay must survive"
        );
    }

    #[test]
    fn read_your_own_write_refresh_spares_past_lease_overlay() {
        let (mut core, _dir) = make_core();
        let task = make_task();

        let txn_a = TxnId::new(2001);
        let key_a = stage_new_collection(&mut core, &task, txn_a, "refresh_a");
        let a_stamp = core.hlc.peek();

        // Advance so txn_A is nominally past-lease before the read.
        core.hlc.update_from_remote(a_stamp + OVERLAY_LEASE_NS + 1);

        // A real in-transaction READ (read-your-own-write scan merge) refreshes
        // the lease via the instrumented `touch_overlay` on the read path.
        let coll_key = (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "refresh_a".to_string(),
        );
        let mut rows: Vec<(StorageKey, Vec<u8>)> = Vec::new();
        core.merge_overlay_into_scan(txn_a, &coll_key, &mut rows, &|_, _| true)
            .expect("merge");

        core.reap_expired_overlays();

        // The read refreshed txn_A's stamp to the current clock, so it survives
        // — proving refresh-on-access keeps a live read-only txn alive.
        assert!(
            core.txn_overlays.contains_key(&txn_a),
            "a txn refreshed by an in-txn read must NOT be reaped"
        );
        assert!(
            core.txn_created_columnar_engines.contains_key(&txn_a),
            "read-refreshed txn_A columnar tracking must be retained"
        );
        assert!(
            core.columnar_engines.contains_key(&key_a),
            "read-refreshed txn_A engine must be retained"
        );
    }

    // ── Spill directory lifecycle ────────────────────────────────────────

    use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;

    /// Stage enough rows under a zero hot-tier threshold that the overlay
    /// spills to its transaction's spill directory.
    fn stage_spilled(core: &mut CoreLoop, txn_id: TxnId) -> std::path::PathBuf {
        core.query_tuning.max_txn_overlay_bytes = 0;
        let coll = (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "spilled".to_string(),
        );
        for n in 1..=20u32 {
            let doc_id = nodedb_types::RowIdentity::from_user_key(format!("r{n}"));
            core.txn_overlay_mut(txn_id)
                .insert_put(coll.clone(), n, &doc_id, vec![n as u8; 64])
                .expect("stage a row");
        }
        let dir = txn_spill_dir(&core.data_dir, core.core_id, txn_id);
        assert!(dir.is_dir(), "the overlay spilled into {}", dir.display());
        dir
    }

    #[test]
    fn drop_txn_overlay_removes_the_spill_directory() {
        let (mut core, _dir) = make_core();
        let txn_id = TxnId::new(41);
        let spill_dir = stage_spilled(&mut core, txn_id);

        let task = make_task();
        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
        assert_eq!(resp.status, Status::Ok);
        assert!(
            !spill_dir.exists(),
            "DropTxnOverlay removes the spill directory"
        );
        assert!(!core.txn_overlays.contains_key(&txn_id));
    }

    #[test]
    fn the_lease_reaper_removes_the_spill_directory() {
        let (mut core, _dir) = make_core();
        let txn_id = TxnId::new(42);
        let spill_dir = stage_spilled(&mut core, txn_id);

        let stamp = core.hlc.peek();
        core.hlc.update_from_remote(stamp + OVERLAY_LEASE_NS + 1);
        core.reap_expired_overlays();
        assert!(!core.txn_overlays.contains_key(&txn_id));
        assert!(
            !spill_dir.exists(),
            "the reaper removes the spill directory"
        );
    }

    #[test]
    fn a_spill_directory_that_cannot_be_removed_fails_the_drop() {
        let (mut core, _dir) = make_core();
        let txn_id = TxnId::new(43);
        let _ = core.txn_overlay_mut(txn_id);
        // A file where the spill directory goes cannot be removed as one.
        let spill_dir = txn_spill_dir(&core.data_dir, core.core_id, txn_id);
        std::fs::create_dir_all(spill_dir.parent().expect("parent")).expect("parent dir");
        std::fs::write(&spill_dir, b"x").expect("blocking file");

        let task = make_task();
        let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
        assert_eq!(resp.status, Status::Error);
        assert!(
            !core.txn_overlays.contains_key(&txn_id),
            "the in-memory release runs before the directory error"
        );
    }
}
