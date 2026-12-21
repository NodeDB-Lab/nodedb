use nodedb_cluster::calvin::types::{PlanReturning, ReturningContract, SchedulerInput};
use nodedb_cluster::calvin::{AbortReason, CalvinCompletionRegistry, SequencerEntry};
use nodedb_query::expr::{BinaryOp, SqlExpr};
use nodedb_types::{ReturningItem, Value};

use super::super::fixtures::{
    apply_frozen_reply, contract, create_sequence, division_by_zero, image_rows, nextval,
    with_contract,
};
use super::*;
use crate::bridge::envelope::{StageVote, Status};
use crate::control::cluster::calvin::scheduler::BarrierEvent;
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    CapturingProposer, lead_data_group, step_down_from_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, staged_response, test_coll_vshard,
};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::wal_replication::types::PlanSequenceEffects;

const TXN: TxnId = TxnId {
    epoch: 3,
    position: 0,
};
/// The vShard of the other plan: not the scheduler's own.
fn peer() -> u32 {
    test_coll_vshard().wrapping_add(1)
}

fn currval_plus_one() -> ReturningItem {
    ReturningItem::Computed {
        name: "n".into(),
        expression: zerompk::to_msgpack_vec(&SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Function {
                name: "currval".into(),
                args: vec![SqlExpr::Literal(Value::String("s".into()))],
            }),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Integer(1))),
        })
        .expect("encode expression"),
    }
}

/// Plan `index` of `items`, evaluated on `vshards`, after the plans
/// `after`.
fn plan(index: u32, items: Vec<ReturningItem>, vshards: &[u32], after: &[u32]) -> PlanReturning {
    let mut plan = contract(items, 10).plans.remove(0);
    plan.plan_index = index;
    plan.vshards = vshards.to_vec();
    plan.sequence_after = after.to_vec();
    plan
}

fn two_plans(first: PlanReturning, second: PlanReturning) -> ReturningContract {
    ReturningContract {
        plans: vec![first, second],
        ..contract(Vec::new(), 10)
    }
}

/// A leader of the scheduler's vShard holding `TXN` with `contract`.
fn leader(
    contract: ReturningContract,
) -> (
    Scheduler,
    (
        tempfile::TempDir,
        crate::bridge::dispatch::CoreChannelDataSide,
    ),
    Arc<CapturingProposer>,
    Arc<CalvinCompletionRegistry>,
) {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, dir, data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), Arc::clone(&registry));
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    lead_data_group(&mut scheduler);
    create_sequence(&scheduler.shared, "s");
    let txn = with_contract(make_local_write_txn(TXN.epoch, TXN.position), contract);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    (scheduler, (dir, data_side), proposer, registry)
}

/// Answer the stage of `TXN` with one image row of local plan `local`,
/// with a commit stage vote.
fn stage(scheduler: &mut Scheduler, local: u32) {
    let pending = scheduler.pending.get_mut(&TXN).expect("staged");
    assert_eq!(pending.commit_state, CommitState::Staged);
    pending.returning.plan_indexes = vec![local];
    pending.returning.images.insert(local, image_rows(1));
    scheduler.resolve_staged_commit(TXN, &staged_response(Status::Ok, Some(StageVote::Commit)));
}

fn waits(scheduler: &Scheduler) -> bool {
    let pending = scheduler.pending.get(&TXN).expect("held");
    pending.commit_state == CommitState::Staged
        && pending.returning.evaluating.is_none()
        && pending.returning.frozen_entry.is_none()
        && pending.returning.wait_due.is_some()
}

fn change_new_leader(scheduler: &mut Scheduler) {
    step_down_from_data_group(scheduler);
    scheduler.refresh_role();
    assert_eq!(
        scheduler
            .pending
            .get(&TXN)
            .map(|pending| pending.commit_state),
        Some(CommitState::Following)
    );
    lead_data_group(scheduler);
}

/// The earlier plan's `nextval('s')` result 7, as the log carries it.
fn earlier_changes() -> BarrierEvent {
    BarrierEvent::Sequences {
        source_vshard: peer(),
        plans: vec![PlanSequenceEffects {
            plan_index: 0,
            effects: vec![FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 7,
            }],
            refused: false,
        }],
    }
}

fn frozen_n(scheduler: &Scheduler) -> (Value, Vec<u8>) {
    let reply = scheduler
        .pending
        .get(&TXN)
        .and_then(|pending| pending.returning.frozen.get(&1))
        .expect("a frozen reply for plan 1");
    (reply.shaped.rows[0]["n"].clone(), reply.payload.clone())
}

fn commit_vote() -> SequencerEntry {
    SequencerEntry::Vote {
        epoch: TXN.epoch,
        position: TXN.position,
        vshard: test_coll_vshard(),
    }
}

/// Plan 1 reads `currval('s') + 1` after plan 0 drew on another vShard.
/// It waits with no vote, across a leader change, until plan 0's
/// changes reach the log. It evaluates `7 + 1`. A leader change before
/// its reply is stored evaluates again from the same log, freezes the
/// same reply, and votes commit once it is stored.
#[tokio::test]
async fn a_dependent_plan_waits_for_the_barrier_and_answers_alike_after_a_leader_change() {
    let (mut scheduler, _dir, proposer, _registry) = leader(two_plans(
        plan(0, vec![nextval("s")], &[peer()], &[]),
        plan(1, vec![currval_plus_one()], &[test_coll_vshard()], &[0]),
    ));
    stage(&mut scheduler, 1);
    assert!(waits(&scheduler), "plan 1 waits for plan 0's changes");
    assert!(proposer.accepted().is_empty(), "no vote while it waits");

    change_new_leader(&mut scheduler);
    stage(&mut scheduler, 1);
    assert!(waits(&scheduler), "the new leader waits too");

    scheduler
        .read_results
        .push(TXN, earlier_changes(), 64, false);
    scheduler.drain_read_results();
    scheduler.settle_returning_eval().await;
    let (n, first) = frozen_n(&scheduler);
    assert_eq!(n, Value::Integer(8), "currval is plan 0's draw");

    change_new_leader(&mut scheduler);
    stage(&mut scheduler, 1);
    scheduler.settle_returning_eval().await;
    assert_eq!(frozen_n(&scheduler).1, first, "the same frozen reply");

    let stored = apply_frozen_reply(&scheduler, TXN);
    assert_eq!(stored.plans[0].payload, first);
    scheduler.vote_stored_frozen_replies();
    assert_eq!(proposer.accepted(), vec![commit_vote()]);
}

/// The earlier plan's leader sends its stored changes on before it
/// votes commit.
#[tokio::test]
async fn an_earlier_plan_sends_its_stored_changes_then_votes() {
    let (mut scheduler, _dir, proposer, _registry) = leader(two_plans(
        plan(0, vec![nextval("s")], &[test_coll_vshard()], &[]),
        plan(1, vec![currval_plus_one()], &[peer()], &[0]),
    ));
    stage(&mut scheduler, 0);
    scheduler.settle_returning_eval().await;
    apply_frozen_reply(&scheduler, TXN);
    scheduler.vote_stored_frozen_replies();

    let pending = scheduler.pending.get(&TXN).expect("parked");
    assert!(pending.returning.sent.contains(&0), "plan 0's changes went");
    assert_eq!(pending.commit_state, CommitState::AwaitingVerdict);
    assert_eq!(proposer.accepted(), vec![commit_vote()]);
}

fn abort_reasons(proposer: &CapturingProposer) -> Vec<AbortReason> {
    proposer
        .accepted()
        .into_iter()
        .filter_map(|entry| match entry {
            SequencerEntry::AbortVote { reason, .. } => Some(reason),
            _ => None,
        })
        .collect()
}

/// The log's timeout entry below the earlier plan's changes ends the
/// wait with an abort vote. The late changes do not count.
#[tokio::test]
async fn a_timeout_before_the_changes_votes_abort() {
    let (mut scheduler, _dir, proposer, _registry) = leader(two_plans(
        plan(0, vec![nextval("s")], &[peer()], &[]),
        plan(1, vec![currval_plus_one()], &[test_coll_vshard()], &[0]),
    ));
    stage(&mut scheduler, 1);
    scheduler
        .read_results
        .push(TXN, BarrierEvent::Timeout, 64, false);
    scheduler
        .read_results
        .push(TXN, earlier_changes(), 64, false);
    scheduler.drain_read_results();

    assert_eq!(
        abort_reasons(&proposer),
        vec![AbortReason::ParticipantError]
    );
    let pending = scheduler.pending.get(&TXN).expect("parked");
    assert_eq!(pending.returning.evaluating, None, "nothing evaluated");
}

/// The earlier participant's refusal ends the wait at once: the slice
/// votes abort with no refusal of its own, so the verdict reports the
/// earlier one, and the vote completes the tally.
#[tokio::test]
async fn an_earlier_refusal_votes_abort_without_a_refusal() {
    let (mut scheduler, _dir, proposer, _registry) = leader(two_plans(
        plan(0, vec![nextval("s")], &[peer()], &[]),
        plan(1, vec![currval_plus_one()], &[test_coll_vshard()], &[0]),
    ));
    stage(&mut scheduler, 1);
    let refusal = BarrierEvent::Sequences {
        source_vshard: peer(),
        plans: vec![PlanSequenceEffects {
            plan_index: 0,
            effects: Vec::new(),
            refused: true,
        }],
    };
    scheduler.read_results.push(TXN, refusal, 64, false);
    scheduler.drain_read_results();

    let votes: Vec<(AbortReason, bool)> = proposer
        .accepted()
        .into_iter()
        .filter_map(|entry| match entry {
            SequencerEntry::AbortVote {
                reason, refusal, ..
            } => Some((reason, refusal.is_some())),
            _ => None,
        })
        .collect();
    assert_eq!(votes, vec![(AbortReason::ParticipantError, false)]);
}

/// An abort vote marks every local plan sent: its refusal went to each
/// participant that follows it.
#[tokio::test]
async fn an_abort_vote_sends_the_refusal_of_every_local_plan() {
    let (mut scheduler, _dir, proposer, _registry) = leader(two_plans(
        plan(0, vec![division_by_zero()], &[test_coll_vshard()], &[]),
        plan(1, vec![currval_plus_one()], &[peer()], &[0]),
    ));
    stage(&mut scheduler, 0);
    scheduler.settle_returning_eval().await;

    assert_eq!(
        abort_reasons(&proposer),
        vec![AbortReason::ParticipantError]
    );
    let pending = scheduler.pending.get(&TXN).expect("parked");
    assert!(pending.returning.sent.contains(&0), "plan 0's refusal went");
}

/// An abort verdict ends the wait: the slice votes abort, evaluates
/// nothing, and drops.
#[tokio::test]
async fn an_abort_verdict_ends_the_wait() {
    let (mut scheduler, _dir, proposer, registry) = leader(two_plans(
        plan(0, vec![nextval("s")], &[peer()], &[]),
        plan(1, vec![currval_plus_one()], &[test_coll_vshard()], &[0]),
    ));
    stage(&mut scheduler, 1);
    registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(TXN.epoch, TXN.position),
        nodedb_cluster::calvin::VerdictOutcome::Abort(AbortReason::ParticipantError.into()),
    );
    scheduler.resume_on_verdict(TXN, false);

    assert_eq!(
        abort_reasons(&proposer),
        vec![AbortReason::ParticipantError]
    );
    assert_eq!(
        scheduler
            .pending
            .get(&TXN)
            .map(|pending| pending.commit_state),
        Some(CommitState::AwaitingDrop)
    );
}
