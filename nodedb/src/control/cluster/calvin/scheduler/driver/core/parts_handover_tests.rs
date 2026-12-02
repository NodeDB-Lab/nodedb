// SPDX-License-Identifier: BUSL-1.1

//! Scheduler tests for multi-part abandonment behind locks, leadership handover
//! (`demote -> promote`), and spilled restage completion.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nodedb_cluster::calvin::types::{
    MultiPartPlans, PartStreamId, PartTasksBuilder, SchedulerInput, SequencedTxn, TxnIdWire,
    VShardParts,
};
use nodedb_cluster::calvin::{CalvinCompletionRegistry, VerdictOutcome};
use nodedb_physical::physical_plan::wire as plan_wire;
use nodedb_physical::physical_plan::{
    CalvinReplySpec, CalvinResolvedPart, DocumentOp, MetaOp, PhysicalPlan, ResolvedTxnOpen,
    ResolvedTxnPart,
};
use nodedb_types::QualifiedCollection;

use super::parts::PartsState;
use super::scheduler::Scheduler;
use super::test_proposer::{CapturingProposer, lead_data_group, step_down_from_data_group};
use super::test_support::{
    build_test_scheduler_with_data_side, error_response, make_local_write_txn, redo_applied,
    staged_response, test_coll_vshard,
};
use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide};
use crate::bridge::envelope::{ErrorCode, Payload, Response, StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::types::DatabaseId;

fn truncate_plan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "test_coll"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    })
}

fn one_truncate() -> Vec<u8> {
    let mut builder = PartTasksBuilder::new();
    let enc = plan_wire::encode(&truncate_plan()).expect("encode task");
    builder
        .push(&enc, &[test_coll_vshard()])
        .expect("push task");
    builder.take().expect("encode part")
}

fn plain_write(epoch: u64, position: u32) -> SequencedTxn {
    let mut txn = make_local_write_txn(epoch, position);
    txn.epoch_vshard_txn_count = 2;
    txn
}

fn two_part_header(epoch: u64, position: u32) -> SequencedTxn {
    let mut txn = plain_write(epoch, position);
    let class = Arc::make_mut(&mut txn.tx_class);
    class.plans = Vec::new();
    class.multi_part = Some(MultiPartPlans {
        stream: PartStreamId { node: 1, seq: 1 },
        part_count: 2,
        total_tasks: 2,
        user_write: true,
        client_write: true,
        edge_write: false,
        per_vshard: vec![VShardParts {
            vshard: test_coll_vshard(),
            parts: 2,
        }],
    });
    txn
}

fn part(epoch: u64, position: u32, index: u32, plans: Vec<u8>) -> SchedulerInput {
    SchedulerInput::TxnPart {
        txn: TxnIdWire { epoch, position },
        index,
        first_task: index,
        plans: Arc::new(plans),
        chunk: None,
    }
}

fn spill_leader() -> (
    Scheduler,
    tempfile::TempDir,
    CoreChannelDataSide,
    Arc<CapturingProposer>,
) {
    let (mut scheduler, dir, data_side) = build_test_scheduler_with_data_side(
        test_coll_vshard(),
        CalvinCompletionRegistry::new_detached(),
    );
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    scheduler.parts = PartsState::new(Some(dir.path()), test_coll_vshard(), 0);
    lead_data_group(&mut scheduler);
    (scheduler, dir, data_side, proposer)
}

async fn answer_request(
    scheduler: &mut Scheduler,
    data_side: &mut CoreChannelDataSide,
    txn_id: TxnId,
    expected: impl Fn(&MetaOp) -> bool,
    mut make_resp: impl FnMut() -> Response,
) {
    let req = data_side
        .request_rx
        .try_pop()
        .expect("expected request on Data Plane");
    match &req.inner.plan {
        PhysicalPlan::Meta(op) => assert!(expected(op), "unexpected meta op: {op:?}"),
        other => panic!("unexpected non-meta plan: {other:?}"),
    }
    let req_id = req.inner.request_id;
    let mut response = make_resp();
    response.request_id = req_id;
    data_side
        .response_tx
        .try_push(BridgeResponse { inner: response })
        .expect("response ring room");
    assert!(scheduler.shared.poll_and_route_responses() >= 1);
    let (got_txn, got_req, resp) =
        tokio::time::timeout(Duration::from_secs(5), scheduler.completion_rx.recv())
            .await
            .expect("completion")
            .expect("channel open");
    assert_eq!((got_txn, got_req), (txn_id, req_id));
    scheduler.handle_completion(got_txn, got_req, resp);
}

fn empty_redo_response() -> Response {
    let mut response = staged_response(Status::Ok, None);
    let resolved = CalvinResolvedPart {
        part: ResolvedTxnPart {
            index: 0,
            bytes: Vec::new(),
            done: true,
            opened: Some(ResolvedTxnOpen {
                len: 0,
                op_count: 0,
                ts_rejected: Vec::new(),
            }),
        },
        reply: Some(CalvinReplySpec::Count(Vec::new())),
    };
    response.payload =
        Payload::from_vec(zerompk::to_msgpack_vec(&resolved).expect("encode resolved answer"));
    response
}

fn has_drop(data_side: &mut CoreChannelDataSide, txn_id: TxnId) -> bool {
    let mut dropped = false;
    while let Ok(request) = data_side.request_rx.try_pop() {
        dropped |= request.inner.plan
            == PhysicalPlan::Meta(MetaOp::CalvinDrop {
                epoch: txn_id.epoch,
                position: txn_id.position,
            });
    }
    dropped
}

#[tokio::test]
async fn an_abandonment_after_the_last_local_part_leaves_the_txn_to_its_verdict() {
    let (mut scheduler, _dir, _data_side) = build_test_scheduler_with_data_side(
        test_coll_vshard(),
        CalvinCompletionRegistry::new_detached(),
    );
    let holder = TxnId::new(6, 0);
    let multi = TxnId::new(6, 1);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(plain_write(6, 0))));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(6, 1))));
    scheduler.process_scheduler_input(part(6, 1, 0, one_truncate()));
    scheduler.process_scheduler_input(part(6, 1, 1, one_truncate()));
    scheduler.process_scheduler_input(SchedulerInput::PartsAbandoned {
        txn: TxnIdWire {
            epoch: 6,
            position: 1,
        },
    });

    scheduler.pending.remove(&holder);
    scheduler.on_unpending_txn_complete(holder, holder);
    assert!(
        scheduler.pending.contains_key(&multi),
        "stages with its parts"
    );
}

#[tokio::test]
async fn an_abandoned_txn_waiting_for_locks_completes_when_granted() {
    let (mut scheduler, _dir, _data_side) = build_test_scheduler_with_data_side(
        test_coll_vshard(),
        CalvinCompletionRegistry::new_detached(),
    );
    let holder = TxnId::new(5, 0);
    let multi = TxnId::new(5, 1);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(plain_write(5, 0))));
    assert!(scheduler.pending.contains_key(&holder));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(5, 1))));
    assert!(scheduler.blocked.contains_key(&multi));
    scheduler.process_scheduler_input(SchedulerInput::PartsAbandoned {
        txn: TxnIdWire {
            epoch: 5,
            position: 1,
        },
    });
    assert!(scheduler.blocked.contains_key(&multi));

    scheduler.pending.remove(&holder);
    scheduler.on_unpending_txn_complete(holder, holder);
    assert!(!scheduler.blocked.contains_key(&multi));
    assert!(!scheduler.pending.contains_key(&multi));
    assert!(scheduler.applied.is_applied(5, 1));
}

#[tokio::test]
async fn multi_part_demote_drops_staged_state_keeps_spill_and_promote_restreams() {
    let (mut scheduler, _dir, mut data_side, _proposer) = spill_leader();
    let txn_id = TxnId::new(30, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(30, 0))));
    scheduler.process_scheduler_input(part(30, 0, 0, one_truncate()));
    scheduler.process_scheduler_input(part(30, 0, 1, one_truncate()));

    let spill_file = scheduler
        .parts
        .spill
        .spill_path(txn_id)
        .expect("spill file present")
        .to_path_buf();
    assert!(spill_file.exists());
    assert!(matches!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::StagingParts { .. })
    ));

    // Demote mid-stream after Part 0 was queued on the Data Plane.
    step_down_from_data_group(&scheduler);
    scheduler.refresh_role();

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    assert!(
        has_drop(&mut data_side, txn_id),
        "demote must dispatch CalvinDrop"
    );
    assert!(
        spill_file.exists(),
        "spill file stays available for promotion"
    );

    // Promote again and stream every spilled part from index 0 cleanly.
    lead_data_group(&mut scheduler);
    scheduler.refresh_role();

    assert!(matches!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::StagingParts { .. })
    ));
    for _ in 0..2 {
        answer_request(
            &mut scheduler,
            &mut data_side,
            txn_id,
            |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
            || staged_response(Status::Ok, Some(StageVote::Commit)),
        )
        .await;
    }
    answer_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStageFinish { .. }),
        || staged_response(Status::Ok, Some(StageVote::Commit)),
    )
    .await;
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );
}

#[tokio::test]
async fn multi_part_restage_restreams_from_spill_and_completes_cleanly() {
    let (mut scheduler, _dir, mut data_side, _proposer) = spill_leader();
    scheduler.config.restage_backoff_ms = 60_000;
    let txn_id = TxnId::new(31, 0);

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(31, 0))));
    scheduler.process_scheduler_input(part(31, 0, 0, one_truncate()));
    scheduler.process_scheduler_input(part(31, 0, 1, one_truncate()));

    let spill_file = scheduler
        .parts
        .spill
        .spill_path(txn_id)
        .expect("spill file present")
        .to_path_buf();
    assert!(spill_file.exists());

    // Fail the first part stage, then deliver COMMIT verdict -> AwaitingRestage.
    answer_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStagePart { .. }),
        || {
            error_response(ErrorCode::Internal {
                detail: "transient part error".to_owned(),
            })
        },
    )
    .await;
    scheduler.registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(txn_id.epoch, txn_id.position),
        VerdictOutcome::Commit,
    );
    scheduler.resume_on_verdict(txn_id, true);

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRestage)
    );
    assert!(has_drop(&mut data_side, txn_id), "failed stage is dropped");
    assert!(spill_file.exists(), "spill file remains intact for restage");

    // Expire backoff and restage all spilled parts through resolve + apply.
    let restage = scheduler
        .restages
        .get_mut(&txn_id)
        .expect("restage entry present");
    // no-determinism: test-only backoff expiry in the past.
    restage.due = Some(Instant::now() - Duration::from_millis(1));
    scheduler.restage_due();
    assert_eq!(
        scheduler
            .shared
            .calvin
            .counters
            .stage_restages
            .load(Ordering::Relaxed),
        1
    );

    for _ in 0..2 {
        answer_request(
            &mut scheduler,
            &mut data_side,
            txn_id,
            |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
            || staged_response(Status::Ok, Some(StageVote::Commit)),
        )
        .await;
    }
    answer_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStageFinish { .. }),
        || staged_response(Status::Ok, Some(StageVote::Commit)),
    )
    .await;
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRedoResolve)
    );

    answer_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| {
            matches!(
                op,
                MetaOp::CalvinResolve {
                    epoch: 31,
                    position: 0,
                    ..
                }
            )
        },
        empty_redo_response,
    )
    .await;
    assert!(matches!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRedoApply { .. })
    ));

    scheduler.handle_calvin_apply_event(txn_id, redo_applied(staged_response(Status::Ok, None)));
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.applied.is_applied(31, 0));
    assert!(!spill_file.exists(), "completion deletes spill file");
}
