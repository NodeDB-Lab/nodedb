// SPDX-License-Identifier: BUSL-1.1

//! Static-set multi-shard Calvin transaction staging.

use std::panic::{AssertUnwindSafe, catch_unwind};

use tracing::{debug, info_span};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::commit_pending::{PendingCommit, StagedPlans};
use crate::data::executor::handlers::control::calvin_reply::CalvinStaging;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;
use nodedb_physical::physical_plan::PhysicalPlan;

use crate::data::executor::handlers::control::calvin_txn_id::calvin_synthetic_txn_id;
use crate::data::panic_payload::panic_payload_to_string;

use super::shared::CalvinExecCtx;
use super::snapshot_vote::CalvinSnapshot;

impl CoreLoop {
    /// Validate a static-set Calvin transaction and stage it for commit.
    ///
    /// Computes the local commit vote by checking whether this participant's
    /// slice of the transaction's versioned read-set is still current at the
    /// snapshot ordinal, then STAGES the write plans into
    /// the synthetic overlay and the commit-pending buffer keyed by
    /// `(epoch, position)`. It performs NO base mutation and fires NO side
    /// effects. Nothing is observable until the apply of the slice's stamped
    /// redo entry installs it, or [`CoreLoop::execute_calvin_drop`] discards
    /// the staged state. The response carries the vote on `stage_vote`. Staging runs
    /// under the epoch's deterministic time anchor, which the pending entry
    /// keeps for resolve. `body_plans` indexes the plans a trigger body
    /// buffered: they stage under `Trigger`, so their rows fire no trigger.
    pub(in crate::data::executor) fn execute_calvin_execute_static(
        &mut self,
        task: &ExecutionTask,
        ctx: CalvinExecCtx,
        tenant_id: &TenantId,
        plans: &[PhysicalPlan],
        snapshot: CalvinSnapshot<'_>,
        body_plans: &[u32],
    ) -> Response {
        let CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        } = ctx;
        let vshard_id = task.request.vshard_id.as_u32();
        debug!(
            core = self.core_id,
            epoch,
            position,
            epoch_system_ms,
            vshard_id,
            plan_count = plans.len(),
            read_count = snapshot.reads.len(),
            "calvin stage for commit"
        );
        let _stage_span = info_span!(
            "executor_stage",
            epoch,
            position,
            vshard = vshard_id,
            tenant_id = tenant_id.as_u64(),
            trace_id = ?task.request.trace_id,
        )
        .entered();

        // Derive the synthetic transaction identity before ANY mutation. A
        // representational failure must not leave either a pending buffer or an
        // overlay behind for a transaction that cannot later be resolved.
        let synthetic_txn_id = match calvin_synthetic_txn_id(epoch, position, vshard_id) {
            Ok(id) => id,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        // Stage every plan before publishing `PendingCommit`. Panic isolation
        // cleans both staging representations after any failure. Staging reads
        // the epoch's time anchor and the transaction's ordinal, so every
        // replica stages the same images.
        let prev_epoch_ms = self.epoch_system_ms;
        let prev_tenant = self.active_tenant.replace(*tenant_id);
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal =
            Some(nodedb_types::calvin_txn_ordinal(epoch_system_ms, position));
        let stage_result = catch_unwind(AssertUnwindSafe(|| {
            let mut staging = CalvinStaging::default();
            for (index, plan) in plans.iter().enumerate() {
                let body = u32::try_from(index).is_ok_and(|index| body_plans.contains(&index));
                self.begin_calvin_plan_staging(task, synthetic_txn_id, *tenant_id, plan, body);
                self.stage_calvin_plan(task, synthetic_txn_id, *tenant_id, plan, &mut staging)?;
                // Test-only fault boundary after a potentially-mutating stage.
                crate::fail_point!(self.fail_scope, "calvin_static::during_overlay_stage");
            }
            // A committed slice cannot abort: every check its install runs
            // runs here, so a refusal is this slice's abort vote.
            self.check_calvin_commit_boundary(task, synthetic_txn_id, *tenant_id, plans)?;
            self.finish_calvin_staging(synthetic_txn_id, tenant_id.as_u64(), staging)
        }));
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        self.active_tenant = prev_tenant;
        let (reply, images) = match stage_result {
            Ok(Ok(parts)) => parts,
            Ok(Err(error)) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
            Err(payload) => {
                return self.calvin_stage_failure(
                    task,
                    epoch,
                    position,
                    vshard_id,
                    ErrorCode::Internal {
                        detail: format!(
                            "panic while staging static Calvin transaction: {}",
                            panic_payload_to_string(payload.as_ref())
                        ),
                    },
                );
            }
        };

        // Local commit vote: did anything this participant's slice read or
        // replaces move past the transaction's snapshot? Read-only: no base
        // mutation here. A conflict vote retains the fully staged state until
        // the durable global verdict.
        let vote = match self.calvin_snapshot_vote(
            task,
            tenant_id.as_u64(),
            &snapshot,
            plans,
            nodedb_types::calvin_txn_ordinal(epoch_system_ms, position),
        ) {
            Ok(vote) => vote,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        // The response carries the staged `RETURNING` images to the leader.
        let payload = match super::shared::stage_images_payload(&images) {
            Ok(payload) => payload,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        // Publish only a fully staged transaction. Resolve reads these plans
        // against the overlay; a global abort drops both.
        self.calvin.commit_pending.insert(
            (epoch, position, vshard_id),
            PendingCommit {
                plans: StagedPlans::Inline(plans.to_vec()),
                tenant_id: *tenant_id,
                epoch_system_ms,
                reply,
                spill_lease: None,
            },
        );

        Response {
            request_id: task.request_id(),
            status: Status::Ok,
            attempt: 1,
            partial: false,
            payload,
            watermark_lsn: self.watermark,
            error_code: None,
            stage_vote: Some(vote),
            read_vshards: crate::types::ReadShards::new(),
            write_set: Vec::new(),
        }
    }
}

impl CoreLoop {
    /// Tell the transaction overlay the source `plan` stages under: `Trigger`
    /// for a body's plan, else the transaction's own.
    pub(super) fn begin_calvin_plan_staging(
        &mut self,
        task: &ExecutionTask,
        txn_id: crate::types::TxnId,
        tenant_id: TenantId,
        plan: &PhysicalPlan,
        body: bool,
    ) {
        let source = if body {
            crate::event::EventSource::Trigger
        } else {
            task.request.event_source
        };
        self.begin_plan_staging(txn_id, source, task.request.database_id, tenant_id, plan);
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::TimeseriesOp;
    use nodedb_types::calvin::VersionedReadEntry;

    use crate::bridge::envelope::StageVote;
    use nodedb_types::{QualifiedCollection, Surrogate};

    use super::*;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::doc_format;
    use crate::data::executor::handlers::transaction::overlay::Staged;
    use crate::types::DatabaseId;

    use super::super::shared::test_support::{
        bulk_delete_plan, bulk_update_plan, canonical_ilp_plan, doc_value, make_task,
        point_insert_plan, seed_row,
    };

    fn stage_at(core: &mut CoreLoop, epoch: u64, plans: &[PhysicalPlan]) -> Response {
        let ctx = CalvinExecCtx {
            epoch,
            position: 0,
            epoch_system_ms: 0,
        };
        core.execute_calvin_execute_static(
            &make_task(),
            ctx,
            &TenantId::new(1),
            plans,
            CalvinSnapshot::NONE,
            &[],
        )
    }

    fn assert_drift_stages_nothing(core: &CoreLoop, response: &Response, epoch: u64) {
        assert_eq!(response.status, Status::Error);
        assert_eq!(
            response.error_code.as_deref(),
            Some(&ErrorCode::OllpRetryRequired)
        );
        assert_eq!(response.stage_vote, Some(StageVote::PredictionDrift));
        let vshard = make_task().request.vshard_id.as_u32();
        assert!(!core.calvin.commit_pending.contains_key(&(epoch, 0, vshard)));
        let synthetic = calvin_synthetic_txn_id(epoch, 0, vshard).unwrap();
        assert!(!core.txn_overlays.contains_key(&synthetic));
    }

    /// A bulk delete whose predicted set misses a matching row votes
    /// `PredictionDrift` on the static path and keeps nothing staged.
    #[test]
    fn static_stage_bulk_delete_drift_votes_prediction_drift_and_stages_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed_row(&mut core, "orders", 10);
        seed_row(&mut core, "orders", 11);

        let response = stage_at(&mut core, 31, &[bulk_delete_plan("orders", Some(vec![10]))]);

        assert_drift_stages_nothing(&core, &response, 31);
    }

    #[test]
    fn static_stage_bulk_update_drift_votes_prediction_drift() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed_row(&mut core, "orders", 10);
        seed_row(&mut core, "orders", 11);

        let response = stage_at(&mut core, 32, &[bulk_update_plan("orders", Some(vec![11]))]);

        assert_drift_stages_nothing(&core, &response, 32);
    }

    /// The prediction is checked at the plan's turn: a row an earlier plan of
    /// the same transaction staged is one the predicate matches.
    #[test]
    fn static_stage_bulk_delete_matches_rows_an_earlier_plan_staged() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

        let response = stage_at(
            &mut core,
            33,
            &[
                point_insert_plan("orders", "o1", 12),
                bulk_delete_plan("orders", Some(vec![12])),
            ],
        );

        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        assert_eq!(response.stage_vote, Some(StageVote::Commit));
    }

    #[test]
    fn static_stage_bulk_delete_without_prediction_votes_participant_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

        let response = stage_at(&mut core, 34, &[bulk_delete_plan("orders", None)]);

        assert_eq!(response.status, Status::Error);
        assert_eq!(response.stage_vote, Some(StageVote::ParticipantError));
    }

    /// A materialized-sum source row whose join value the plan's resolution
    /// does not cover votes `PredictionDrift`. A covered one stages.
    #[test]
    fn static_stage_bulk_delete_with_uncovered_sum_target_votes_prediction_drift() {
        use crate::data::executor::handlers::transaction::redo_apply::calvin_fold_tests::{
            SOURCE, TARGET, configure_sum,
        };
        let source_row = |core: &mut CoreLoop, surrogate: u32, account: &str| {
            let body = doc_format::encode_to_msgpack(
                &serde_json::json!({"account_id": account, "amount": 5}),
            );
            core.sparse
                .put(
                    DatabaseId::DEFAULT.as_u64(),
                    1,
                    SOURCE,
                    &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
                    &body,
                    core.bitemporal_ordinal(),
                )
                .expect("seed source row");
        };
        let resolved_delete = |predicted: Vec<u32>| {
            let mut plan = bulk_delete_plan(SOURCE, Some(predicted));
            if let PhysicalPlan::Document(
                nodedb_physical::physical_plan::DocumentOp::BulkDelete {
                    resolved_sum_targets,
                    ..
                },
            ) = &mut plan
            {
                *resolved_sum_targets =
                    vec![nodedb_physical::physical_plan::ResolvedSumTarget::new(
                        TARGET,
                        "a1",
                        Surrogate::new(4242),
                    )];
            }
            plan
        };

        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        configure_sum(&mut core);
        source_row(&mut core, 5, "a2");
        let drifted = stage_at(&mut core, 35, &[resolved_delete(vec![5])]);
        assert_drift_stages_nothing(&core, &drifted, 35);

        // The covered delete folds into target row `a1`, which the install
        // reads, so the row is stored.
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        configure_sum(&mut core);
        source_row(&mut core, 6, "a1");
        core.sparse
            .put(
                DatabaseId::DEFAULT.as_u64(),
                1,
                TARGET,
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(4242)),
                &doc_format::encode_to_msgpack(&serde_json::json!({"id": "a1", "balance": "100"})),
                core.bitemporal_ordinal(),
            )
            .expect("seed target row");
        let covered = stage_at(&mut core, 36, &[resolved_delete(vec![6])]);
        assert_eq!(covered.status, Status::Ok, "{:?}", covered.error_code);
    }

    #[test]
    fn calvin_execute_static_stages_point_insert_into_overlay() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

        let task = make_task();
        let tenant_id = TenantId::new(1);
        let plans = vec![point_insert_plan("orders", "o1", 7)];
        let ctx = CalvinExecCtx {
            epoch: 1,
            position: 0,
            epoch_system_ms: 0,
        };

        let resp = core.execute_calvin_execute_static(
            &task,
            ctx,
            &tenant_id,
            &plans,
            CalvinSnapshot::NONE,
            &[],
        );
        assert_eq!(resp.status, Status::Ok);
        // An empty read-set is current.
        assert_eq!(resp.stage_vote, Some(StageVote::Commit));

        let vshard_id = task.request.vshard_id.as_u32();

        // `commit_pending` holds the staged plans resolve reads.
        assert!(
            core.calvin.commit_pending.contains_key(&(1, 0, vshard_id)),
            "commit_pending must hold the staged transaction"
        );

        // The synthetic overlay entry additionally holds the resolved
        // post-image for the concrete point-write plan.
        let synthetic = calvin_synthetic_txn_id(1, 0, vshard_id).unwrap();
        let coll_key = (DatabaseId::DEFAULT, tenant_id, "orders".to_string());
        let expected_body = doc_format::canonicalize_document_for_storage(&doc_value("a", "1"));
        assert_eq!(
            core.staged_row(synthetic, &coll_key, 7).unwrap(),
            Some(Staged::Put(expected_body)),
            "the Calvin write plan must be staged into the synthetic-TxnId overlay"
        );
    }

    /// A predicate read of `collection`, homed on the collection's vShard.
    fn predicate_read(collection: &str) -> VersionedReadEntry {
        VersionedReadEntry {
            engine: nodedb_types::calvin::EngineTag::Document,
            collection: collection.to_string(),
            key: nodedb_types::calvin::ReadKeyIdent::Predicate,
            home_vshard: None,
        }
    }

    /// Store a version of row `surrogate` of `collection` at `ordinal`.
    fn version_at(core: &mut CoreLoop, collection: &str, surrogate: u32, ordinal: i64) {
        core.sparse
            .put(
                DatabaseId::DEFAULT.as_u64(),
                1,
                collection,
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
                &doc_value("a", "1"),
                ordinal,
            )
            .expect("store version");
    }

    /// Stage one insert into `collection` at `(3, position)` on the
    /// collection's vShard, with a predicate read of `collection` taken at
    /// `snapshot`.
    fn stage_with_snapshot(
        core: &mut CoreLoop,
        position: u32,
        collection: &str,
        snapshot: i64,
    ) -> (Response, ExecutionTask) {
        let task = crate::data::executor::core_loop::tests::task_with_vshard(
            crate::data::executor::core_loop::newest_ordinals::collection_vshard(
                DatabaseId::DEFAULT,
                collection,
            )
            .unwrap(),
        );
        let reads = [predicate_read(collection)];
        let resp = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 3,
                position,
                epoch_system_ms: 0,
            },
            &TenantId::new(1),
            &[point_insert_plan(collection, "o1", 7)],
            CalvinSnapshot {
                reads: &reads,
                ordinal: Some(snapshot),
            },
            &[],
        );
        (resp, task)
    }

    #[test]
    fn static_stage_with_a_superseded_read_votes_serialization_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        version_at(&mut core, "orders", 9, 20);
        let (resp, task) = stage_with_snapshot(&mut core, 0, "orders", 10);

        assert_eq!(resp.status, Status::Ok);
        assert_eq!(resp.stage_vote, Some(StageVote::SerializationConflict));
        // A stale slice stays staged until the global verdict drops it.
        let vshard = task.request.vshard_id.as_u32();
        assert!(core.calvin.commit_pending.contains_key(&(3, 0, vshard)));
    }

    #[test]
    fn static_stage_with_a_current_read_votes_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        version_at(&mut core, "orders", 9, 20);
        let (resp, _) = stage_with_snapshot(&mut core, 1, "orders", 20);

        assert_eq!(resp.status, Status::Ok);
        assert_eq!(resp.stage_vote, Some(StageVote::Commit));
    }

    /// The stage replaces row 7. A version of row 7 above the snapshot is a
    /// write-write conflict: the first committer wins.
    #[test]
    fn static_stage_over_a_row_written_after_the_snapshot_votes_serialization_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        version_at(&mut core, "orders", 7, 30);
        let task = make_task();
        let resp = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 4,
                position: 0,
                epoch_system_ms: 0,
            },
            &TenantId::new(1),
            &[PhysicalPlan::Document(
                nodedb_physical::physical_plan::DocumentOp::PointPut {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
                    document_id: "o1".into(),
                    value: doc_value("a", "2"),
                    surrogate: Surrogate::new(7),
                    pk_bytes: Vec::new(),
                    returning: None,
                    rls_filters: Vec::new(),
                    resolved_sum_targets: Vec::new(),
                    rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    valid_time: Default::default(),
                    expected_version: None,
                },
            )],
            CalvinSnapshot {
                reads: &[],
                ordinal: Some(10),
            },
            &[],
        );
        assert_eq!(resp.stage_vote, Some(StageVote::SerializationConflict));
    }

    /// Stage `plans` at `(5, position)` on the vShard of `orders`, with a
    /// predicate read of `orders` taken at `snapshot`.
    fn stage_orders_at_snapshot(
        core: &mut CoreLoop,
        position: u32,
        plans: &[PhysicalPlan],
        snapshot: i64,
    ) -> Response {
        let task = crate::data::executor::core_loop::tests::task_with_vshard(
            crate::data::executor::core_loop::newest_ordinals::collection_vshard(
                DatabaseId::DEFAULT,
                "orders",
            )
            .unwrap(),
        );
        let reads = [predicate_read("orders")];
        core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 5,
                position,
                epoch_system_ms: 0,
            },
            &TenantId::new(1),
            plans,
            CalvinSnapshot {
                reads: &reads,
                ordinal: Some(snapshot),
            },
            &[],
        )
    }

    /// `plan` with its match cut set to the transaction snapshot `ordinal`.
    fn at_snapshot(mut plan: PhysicalPlan, ordinal: i64) -> PhysicalPlan {
        if let PhysicalPlan::Document(
            nodedb_physical::physical_plan::DocumentOp::BulkDelete { system_time, .. }
            | nodedb_physical::physical_plan::DocumentOp::BulkUpdate { system_time, .. },
        ) = &mut plan
        {
            *system_time = nodedb_types::SystemTimeScope::TxnSnapshot {
                ordinal,
                cut_marker: 0,
            };
        }
        plan
    }

    /// A Calvin predicate write matches at the transaction's snapshot, as a
    /// session stage does. A row committed after the snapshot is no
    /// prediction drift. The serialization vote refuses the transaction.
    #[test]
    fn a_calvin_bulk_delete_matches_at_the_snapshot_and_the_vote_refuses_a_later_row() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        version_at(&mut core, "orders", 10, 10);
        version_at(&mut core, "orders", 11, 30);
        let plan = at_snapshot(bulk_delete_plan("orders", Some(vec![10])), 20);

        let resp = stage_orders_at_snapshot(&mut core, 0, &[plan], 20);

        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(resp.stage_vote, Some(StageVote::SerializationConflict));
    }

    /// An update matches at the snapshot alike, and commits when nothing
    /// moved past it.
    #[test]
    fn a_calvin_bulk_update_matches_at_the_snapshot_and_commits_when_current() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        version_at(&mut core, "orders", 10, 10);
        let plan = at_snapshot(bulk_update_plan("orders", Some(vec![10])), 20);

        let resp = stage_orders_at_snapshot(&mut core, 1, &[plan], 20);

        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(resp.stage_vote, Some(StageVote::Commit));
    }

    /// A prediction that misses a row visible at the snapshot still drifts.
    #[test]
    fn a_calvin_bulk_update_that_misses_a_snapshot_row_drifts() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        version_at(&mut core, "orders", 10, 10);
        version_at(&mut core, "orders", 11, 15);
        let plan = at_snapshot(bulk_update_plan("orders", Some(vec![10])), 20);

        let resp = stage_orders_at_snapshot(&mut core, 2, &[plan], 20);

        assert_eq!(resp.status, Status::Error);
        assert_eq!(resp.stage_vote, Some(StageVote::PredictionDrift));
    }

    #[test]
    fn synthetic_id_failure_leaves_no_pending_or_overlay_state() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let tenant_id = TenantId::new(1);
        let epoch_outside_synthetic_range = 1_u64 << 33;

        let response = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: epoch_outside_synthetic_range,
                position: 0,
                epoch_system_ms: 0,
            },
            &tenant_id,
            &[point_insert_plan("orders", "o1", 7)],
            CalvinSnapshot::NONE,
            &[],
        );

        assert_eq!(response.status, Status::Error);
        assert_eq!(response.stage_vote, Some(StageVote::ParticipantError));
        assert!(core.calvin.commit_pending.is_empty());
        assert!(core.txn_overlays.is_empty());
        assert!(core.graph_txn_overlays.is_empty());
    }

    #[test]
    fn static_stage_error_cleans_all_prior_overlay_state_before_voting_abort() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
        core.metrics = Some(metrics.clone());
        let gauge = || {
            metrics
                .active_txn_overlays
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let baseline = gauge();
        let task = make_task();
        let tenant_id = TenantId::new(1);
        let ctx = CalvinExecCtx {
            epoch: 9,
            position: 3,
            epoch_system_ms: 0,
        };
        let vshard = task.request.vshard_id.as_u32();
        let synthetic = calvin_synthetic_txn_id(9, 3, vshard).unwrap();
        core.graph_txn_overlay_mut(synthetic);
        assert_eq!(
            gauge(),
            baseline + 1,
            "graph staging must increment the gauge"
        );
        // The first plan adds a document overlay; the second is invalid without
        // an OLLP prediction and must clean both overlays atomically.
        let plans = vec![
            point_insert_plan("orders", "o1", 7),
            bulk_delete_plan("orders", None),
        ];

        let response = core.execute_calvin_execute_static(
            &task,
            ctx,
            &tenant_id,
            &plans,
            CalvinSnapshot::NONE,
            &[],
        );

        assert_eq!(response.status, Status::Error);
        assert_eq!(response.stage_vote, Some(StageVote::ParticipantError));
        assert!(!core.calvin.commit_pending.contains_key(&(9, 3, vshard)));
        assert!(!core.txn_overlays.contains_key(&synthetic));
        assert!(!core.graph_txn_overlays.contains_key(&synthetic));
        assert_eq!(
            gauge(),
            baseline,
            "failed staging must restore the overlay gauge"
        );
    }

    #[test]
    fn static_stage_error_also_cleans_existing_graph_overlay_for_synthetic_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let tenant_id = TenantId::new(1);
        let vshard = task.request.vshard_id.as_u32();
        let synthetic = calvin_synthetic_txn_id(9, 5, vshard).unwrap();
        // Use the graph-overlay choke point so this regression also covers its
        // gauge accounting without requiring a graph catalog fixture.
        core.graph_txn_overlay_mut(synthetic);

        let response = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 9,
                position: 5,
                epoch_system_ms: 0,
            },
            &tenant_id,
            &[bulk_delete_plan("orders", None)],
            CalvinSnapshot::NONE,
            &[],
        );

        assert_eq!(response.stage_vote, Some(StageVote::ParticipantError));
        assert!(!core.graph_txn_overlays.contains_key(&synthetic));
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn static_stage_panic_cleans_prior_overlay_state_before_voting_abort() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
        core.metrics = Some(metrics.clone());
        let gauge = || {
            metrics
                .active_txn_overlays
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let baseline = gauge();
        let task = make_task();
        let tenant_id = TenantId::new(1);
        let ctx = CalvinExecCtx {
            epoch: 9,
            position: 4,
            epoch_system_ms: 0,
        };
        let vshard = task.request.vshard_id.as_u32();
        let synthetic = calvin_synthetic_txn_id(9, 4, vshard).unwrap();
        core.graph_txn_overlay_mut(synthetic);
        assert_eq!(
            gauge(),
            baseline + 1,
            "graph staging must increment the gauge"
        );
        let _fail = crate::fail_point::FailGuard::install(
            "calvin_static::during_overlay_stage",
            crate::fail_point::FailAction::Panic,
        );

        let response = core.execute_calvin_execute_static(
            &task,
            ctx,
            &tenant_id,
            &[point_insert_plan("orders", "o1", 7)],
            CalvinSnapshot::NONE,
            &[],
        );

        assert_eq!(response.status, Status::Error);
        assert_eq!(response.stage_vote, Some(StageVote::ParticipantError));
        assert!(!core.calvin.commit_pending.contains_key(&(9, 4, vshard)));
        assert!(!core.txn_overlays.contains_key(&synthetic));
        assert!(!core.graph_txn_overlays.contains_key(&synthetic));
        assert_eq!(
            gauge(),
            baseline,
            "panic cleanup must restore the overlay gauge"
        );
    }

    #[test]
    fn static_calvin_ilp_staging_is_all_or_abort() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let tenant = TenantId::new(1);
        let vshard = task.request.vshard_id.as_u32();
        let synthetic = calvin_synthetic_txn_id(21, 1, vshard).expect("synthetic transaction id");

        let malformed = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cpu"),
            payload: vec![0xc1],
            format: "ilp-msgpack".to_owned(),
            wal_lsn: None,
            surrogates: vec![Surrogate::new(1)],
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        });
        let failed = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 21,
                position: 1,
                epoch_system_ms: 0,
            },
            &tenant,
            &[malformed],
            CalvinSnapshot::NONE,
            &[],
        );
        assert_eq!(failed.stage_vote, Some(StageVote::ParticipantError));
        assert!(matches!(
            failed.error_code.as_deref(),
            Some(ErrorCode::RejectedPrevalidation { .. })
        ));
        assert!(!core.calvin.commit_pending.contains_key(&(21, 1, vshard)));
        assert!(!core.txn_overlays.contains_key(&synthetic));

        let valid = canonical_ilp_plan("cpu", vec!["cpu value=1i", "cpu value=2i"], vec![1, 2]);
        let staged = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 21,
                position: 1,
                epoch_system_ms: 0,
            },
            &tenant,
            &[valid],
            CalvinSnapshot::NONE,
            &[],
        );
        assert_eq!(staged.stage_vote, Some(StageVote::Commit));
        assert_eq!(
            core.txn_overlays
                .get(&synthetic)
                .map(|overlay| overlay.len().unwrap()),
            Some(2)
        );

        let mismatch = canonical_ilp_plan("cpu", vec!["memory value=1i"], vec![3]);
        let failed = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 21,
                position: 2,
                epoch_system_ms: 0,
            },
            &tenant,
            &[mismatch],
            CalvinSnapshot::NONE,
            &[],
        );
        let mismatch_id = calvin_synthetic_txn_id(21, 2, vshard).expect("synthetic transaction id");
        assert_eq!(failed.stage_vote, Some(StageVote::ParticipantError));
        assert!(!core.calvin.commit_pending.contains_key(&(21, 2, vshard)));
        assert!(!core.txn_overlays.contains_key(&mismatch_id));

        core.ts_tuning.max_tag_cardinality = 1;
        let overflow = canonical_ilp_plan(
            "cpu",
            vec!["cpu,host=a value=1i", "cpu,host=b value=2i"],
            vec![4, 5],
        );
        let failed = core.execute_calvin_execute_static(
            &task,
            CalvinExecCtx {
                epoch: 21,
                position: 3,
                epoch_system_ms: 0,
            },
            &tenant,
            &[overflow],
            CalvinSnapshot::NONE,
            &[],
        );
        let overflow_id = calvin_synthetic_txn_id(21, 3, vshard).expect("synthetic transaction id");
        assert_eq!(failed.status, Status::Error);
        assert_eq!(failed.stage_vote, Some(StageVote::ParticipantError));
        assert!(matches!(
            failed.error_code.as_deref(),
            Some(ErrorCode::RejectedPrevalidation { .. })
        ));
        assert!(
            !core.calvin.commit_pending.contains_key(&(21, 3, vshard)),
            "a rejected stage cannot reach the TransactionRedo-producing resolve path"
        );
        assert!(!core.txn_overlays.contains_key(&overflow_id));
    }
}
