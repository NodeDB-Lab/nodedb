// SPDX-License-Identifier: BUSL-1.1

//! Tests for multi-part assembly, spill store integration, chunk reassembly,
//! and abandonment cleanup.

use std::sync::Arc;

use nodedb_cluster::calvin::types::{
    MultiPartPlans, PartStreamId, PartTasksBuilder, SchedulerInput, SequencedTxn, TaskChunk,
    TxnIdWire, VShardParts,
};
use nodedb_cluster::calvin::{AbortReason, CalvinCompletionRegistry, SequencerEntry};
use nodedb_physical::physical_plan::wire as plan_wire;
use nodedb_physical::physical_plan::{DocumentOp, MetaOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

use super::owed::OwedKind;
use super::parts::PartsState;
use super::scheduler::Scheduler;
use super::test_proposer::{CapturingProposer, lead_data_group};
use super::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, staged_response, test_coll_vshard,
};
use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide};
use crate::bridge::envelope::Status;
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

fn part_tasks(tasks: &[(Vec<u8>, u32)]) -> Vec<u8> {
    let mut builder = PartTasksBuilder::new();
    for (bytes, home) in tasks {
        builder.push(bytes, &[*home]).expect("push a task");
    }
    builder.take().expect("encode the part")
}

fn encoded(plan: &PhysicalPlan) -> Vec<u8> {
    plan_wire::encode(plan).expect("encode one task")
}

fn plain_write(epoch: u64, position: u32) -> SequencedTxn {
    let mut txn = make_local_write_txn(epoch, position);
    txn.epoch_vshard_txn_count = 2;
    txn
}

fn header(epoch: u64, position: u32, parts: u32, tasks: u32) -> SequencedTxn {
    let mut txn = plain_write(epoch, position);
    let class = std::sync::Arc::make_mut(&mut txn.tx_class);
    class.plans = Vec::new();
    class.multi_part = Some(MultiPartPlans {
        stream: PartStreamId { node: 1, seq: 1 },
        part_count: parts,
        total_tasks: tasks,
        user_write: true,
        client_write: true,
        edge_write: false,
        per_vshard: vec![VShardParts {
            vshard: test_coll_vshard(),
            parts,
        }],
    });
    txn
}

fn two_part_header(epoch: u64, position: u32) -> SequencedTxn {
    header(epoch, position, 2, 2)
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

fn chunk_part(
    epoch: u64,
    index: u32,
    task: u32,
    bytes: &[u8],
    offset: u64,
    total_len: u64,
) -> SchedulerInput {
    SchedulerInput::TxnPart {
        txn: TxnIdWire { epoch, position: 0 },
        index,
        first_task: task,
        plans: Arc::new(bytes.to_vec()),
        chunk: Some(TaskChunk { offset, total_len }),
    }
}

fn one_truncate() -> Vec<u8> {
    part_tasks(&[(encoded(&truncate_plan()), test_coll_vshard())])
}

fn leading_scheduler() -> (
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
    lead_data_group(&mut scheduler);
    (scheduler, dir, data_side, proposer)
}

fn any_stage_reached_data_plane(data_side: &mut CoreChannelDataSide) -> bool {
    let mut reached = false;
    while let Ok(request) = data_side.request_rx.try_pop() {
        reached |= matches!(
            request.inner.plan,
            PhysicalPlan::Meta(
                MetaOp::CalvinExecuteStatic { .. }
                    | MetaOp::CalvinStagePart { .. }
                    | MetaOp::CalvinStageFinish { .. }
            )
        );
    }
    reached
}

async fn answer_next_request(
    scheduler: &mut Scheduler,
    data_side: &mut CoreChannelDataSide,
    txn_id: TxnId,
    expected: impl Fn(&MetaOp) -> bool,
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
    let mut response =
        staged_response(Status::Ok, Some(crate::bridge::envelope::StageVote::Commit));
    response.request_id = req_id;
    data_side
        .response_tx
        .try_push(BridgeResponse { inner: response })
        .expect("response ring room");
    assert!(scheduler.shared.poll_and_route_responses() >= 1);
    let (got_txn, got_req, resp) = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        scheduler.completion_rx.recv(),
    )
    .await
    .expect("completion")
    .expect("channel open");
    assert_eq!((got_txn, got_req), (txn_id, req_id));
    scheduler.handle_completion(got_txn, got_req, resp);
}

async fn rejected_then_dropped_at_its_verdict(
    scheduler: &mut Scheduler,
    data_side: &mut CoreChannelDataSide,
    proposer: &CapturingProposer,
    txn_id: TxnId,
    next: SequencedTxn,
) {
    let pending = scheduler
        .pending
        .get(&txn_id)
        .expect("waits for its verdict");
    assert_eq!(pending.commit_state, CommitState::AwaitingVerdict);
    assert!(pending.stage_error.is_some(), "the rejection is recorded");
    assert!(!scheduler.parts.is_awaiting(txn_id));
    assert!(scheduler.owed.contains_key(&(txn_id, OwedKind::Vote)));
    assert!(proposer.accepted().contains(&SequencerEntry::AbortVote {
        epoch: txn_id.epoch,
        position: txn_id.position,
        vshard: test_coll_vshard(),
        reason: AbortReason::PlanRejected,
        refusal: None,
    }));
    assert!(!scheduler.applied.is_applied(txn_id.epoch, txn_id.position));

    let next_id = TxnId::new(next.epoch, next.position);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(next)));
    assert!(
        scheduler.blocked.contains_key(&next_id),
        "the rejected txn holds its locks"
    );

    scheduler.registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(txn_id.epoch, txn_id.position),
        nodedb_cluster::calvin::VerdictOutcome::Abort(AbortReason::PlanRejected.into()),
    );
    scheduler.resume_on_verdict(txn_id, false);
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingDrop)
    );
    assert!(
        !any_stage_reached_data_plane(data_side),
        "no plan of the rejected txn stages"
    );
    assert!(!scheduler.applied.is_applied(txn_id.epoch, txn_id.position));

    scheduler.finish_drop(txn_id, &staged_response(Status::Ok, None));
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.applied.is_applied(txn_id.epoch, txn_id.position));
    assert!(
        proposer.accepted().iter().any(|entry| matches!(
            entry,
            SequencerEntry::CompletionAck { epoch, position, .. }
                if *epoch == txn_id.epoch && *position == txn_id.position
        )),
        "the dropped txn acks"
    );
    assert!(!scheduler.blocked.contains_key(&next_id));
    assert!(
        scheduler.pending.contains_key(&next_id),
        "the freed locks let the next txn stage"
    );
}

#[tokio::test]
async fn a_multi_part_txn_stages_once_every_part_arrived() {
    let (mut scheduler, dir, mut data_side, _proposer) = leading_scheduler();
    scheduler.parts = PartsState::new(Some(dir.path()), test_coll_vshard(), 0);
    let txn_id = TxnId::new(3, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(3, 0))));
    assert!(
        scheduler.parts.is_awaiting(txn_id),
        "locks held, parts missing"
    );
    assert!(!scheduler.pending.contains_key(&txn_id));

    scheduler.process_scheduler_input(part(3, 0, 0, one_truncate()));
    assert!(
        scheduler.parts.is_awaiting(txn_id),
        "one part still missing"
    );
    let spill_file = scheduler
        .parts
        .spill
        .spill_path(txn_id)
        .expect("spill threshold 0 must spill")
        .to_path_buf();
    assert!(spill_file.exists());

    scheduler.process_scheduler_input(part(3, 0, 1, one_truncate()));
    assert!(!scheduler.parts.is_awaiting(txn_id));
    assert!(
        scheduler
            .pending
            .get(&txn_id)
            .is_some_and(|p| p.txn.local_plans.is_none()),
        "multi-part txns never allocate LocalPlans"
    );
    assert!(matches!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::StagingParts { .. })
    ));

    answer_next_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
    )
    .await;
    answer_next_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
    )
    .await;
    answer_next_request(&mut scheduler, &mut data_side, txn_id, |op| {
        matches!(op, MetaOp::CalvinStageFinish { .. })
    })
    .await;
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );

    scheduler.release_and_mark_applied(
        txn_id,
        txn_id,
        crate::control::cluster::calvin::scheduler::driver::core::process::LedgerMark::Terminal,
    );
    assert!(!spill_file.exists(), "completion deletes spill file");
}

#[tokio::test]
async fn a_task_split_over_chunk_parts_stages_whole() {
    let (mut scheduler, _dir, mut data_side, _proposer) = leading_scheduler();
    let txn_id = TxnId::new(7, 0);
    let task = zerompk::to_msgpack_vec(&truncate_plan()).expect("encode one task");
    let half = task.len() / 2;
    let total = task.len() as u64;
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(header(7, 0, 3, 2))));
    scheduler.process_scheduler_input(part(7, 0, 0, one_truncate()));
    scheduler.process_scheduler_input(chunk_part(7, 1, 1, &task[..half], 0, total));
    assert!(scheduler.parts.is_awaiting(txn_id), "the task is half here");
    scheduler.process_scheduler_input(chunk_part(7, 2, 1, &task[half..], half as u64, total));

    answer_next_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
    )
    .await;
    answer_next_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
    )
    .await;
    answer_next_request(&mut scheduler, &mut data_side, txn_id, |op| {
        matches!(op, MetaOp::CalvinStageFinish { .. })
    })
    .await;
}

#[tokio::test]
async fn chunk_parts_out_of_order_and_repeated_stage_whole() {
    let (mut scheduler, _dir, mut data_side, _proposer) = leading_scheduler();
    let txn_id = TxnId::new(9, 0);
    let task = zerompk::to_msgpack_vec(&truncate_plan()).expect("encode one task");
    let third = task.len() / 3;
    let total = task.len() as u64;
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(header(9, 0, 3, 1))));
    scheduler.process_scheduler_input(chunk_part(
        9,
        1,
        0,
        &task[third..2 * third],
        third as u64,
        total,
    ));
    scheduler.process_scheduler_input(chunk_part(9, 0, 0, &task[..third], 0, total));
    scheduler.process_scheduler_input(chunk_part(
        9,
        1,
        0,
        &task[third..2 * third],
        third as u64,
        total,
    ));
    assert!(scheduler.parts.is_awaiting(txn_id), "one chunk missing");
    scheduler.process_scheduler_input(chunk_part(
        9,
        2,
        0,
        &task[2 * third..],
        2 * third as u64,
        total,
    ));

    answer_next_request(
        &mut scheduler,
        &mut data_side,
        txn_id,
        |op| matches!(op, MetaOp::CalvinStagePart { plans, .. } if plans == &[truncate_plan()]),
    )
    .await;
    answer_next_request(&mut scheduler, &mut data_side, txn_id, |op| {
        matches!(op, MetaOp::CalvinStageFinish { .. })
    })
    .await;
}

#[tokio::test]
async fn a_chunk_that_skips_bytes_is_rejected_before_it_stages() {
    let (mut scheduler, _dir, mut data_side, proposer) = leading_scheduler();
    let txn_id = TxnId::new(8, 0);
    let task = zerompk::to_msgpack_vec(&truncate_plan()).expect("encode one task");
    let total = task.len() as u64;
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(header(8, 0, 2, 1))));
    scheduler.process_scheduler_input(chunk_part(8, 0, 0, &task[..2], 0, total));
    scheduler.process_scheduler_input(chunk_part(8, 1, 0, &task[3..], 3, total));

    rejected_then_dropped_at_its_verdict(
        &mut scheduler,
        &mut data_side,
        &proposer,
        txn_id,
        plain_write(8, 1),
    )
    .await;
}

#[tokio::test]
async fn a_late_part_that_fails_rejects_the_txn_before_the_earlier_parts_stage() {
    let (mut scheduler, _dir, mut data_side, proposer) = leading_scheduler();
    let txn_id = TxnId::new(3, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(3, 0))));
    scheduler.process_scheduler_input(part(3, 0, 0, one_truncate()));
    scheduler.process_scheduler_input(part(3, 0, 1, vec![0xc1, 0xff, 0x00]));

    rejected_then_dropped_at_its_verdict(
        &mut scheduler,
        &mut data_side,
        &proposer,
        txn_id,
        plain_write(3, 1),
    )
    .await;
}

#[tokio::test]
async fn an_abandoned_txn_holding_its_locks_completes_frees_locks_and_deletes_spill() {
    let (mut scheduler, dir, _data_side, _proposer) = leading_scheduler();
    scheduler.parts = PartsState::new(Some(dir.path()), test_coll_vshard(), 0);
    let txn_id = TxnId::new(4, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(4, 0))));
    scheduler.process_scheduler_input(part(4, 0, 0, one_truncate()));
    let spill_file = scheduler
        .parts
        .spill
        .spill_path(txn_id)
        .expect("spill file created")
        .to_path_buf();
    assert!(spill_file.exists());

    scheduler.process_scheduler_input(SchedulerInput::PartsAbandoned {
        txn: TxnIdWire {
            epoch: 4,
            position: 0,
        },
    });

    assert!(!spill_file.exists(), "abandonment must delete spill file");
    assert!(!scheduler.parts.is_awaiting(txn_id));
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.applied.is_applied(4, 0));
    scheduler.process_scheduler_input(part(4, 0, 1, one_truncate()));
    assert!(!scheduler.pending.contains_key(&txn_id));

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(plain_write(4, 1))));
    assert!(scheduler.pending.contains_key(&TxnId::new(4, 1)));
}

#[tokio::test]
async fn part_spill_quota_overflow_refuses_with_execution_limit_exceeded() {
    let (mut scheduler, dir, _data_side, proposer) = leading_scheduler();
    let tid = crate::types::TenantId::new(1);
    let payload = one_truncate();
    scheduler
        .shared
        .spill_quota
        .set_tenant_limit(tid, payload.len() as u64);
    scheduler.parts = PartsState::new(Some(dir.path()), test_coll_vshard(), 0)
        .with_spill_quota(Arc::clone(&scheduler.shared.spill_quota));

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(two_part_header(9, 0))));
    scheduler.process_scheduler_input(part(9, 0, 0, payload.clone()));
    assert_eq!(
        scheduler.shared.spill_quota.active_bytes(tid),
        payload.len() as u64
    );

    // Part 1 overflows the tenant spill cap: cleanup runs immediately and leader votes 54000.
    scheduler.process_scheduler_input(part(9, 0, 1, payload));
    assert_eq!(scheduler.shared.spill_quota.active_bytes(tid), 0);
    let refused = proposer
        .accepted()
        .into_iter()
        .find_map(|entry| match entry {
            SequencerEntry::AbortVote {
                epoch: 9,
                position: 0,
                reason: AbortReason::ParticipantError,
                refusal: Some(bytes),
                ..
            } => Some(bytes),
            _ => None,
        });
    let refusal = refused.expect("participant abort refusal encoded");
    let err = crate::control::planner::calvin::calvin_abort_error(
        nodedb_cluster::calvin::AbortCause::refused(refusal),
    );
    assert!(matches!(err, crate::Error::ExecutionLimitExceeded { .. }));
}
