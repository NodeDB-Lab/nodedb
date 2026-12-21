use std::sync::Arc;
use std::time::Duration;

use nodedb_cluster::calvin::types::SchedulerInput;
use nodedb_cluster::calvin::{CalvinCompletionRegistry, VerdictOutcome};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::MetaOp;

use super::*;
use crate::bridge::dispatch::CoreChannelDataSide;
use crate::bridge::envelope::{ErrorCode, StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    lead_data_group, step_down_from_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, error_response, make_local_write_txn, staged_response,
    test_coll_vshard,
};

/// A data-group leader on the `test_coll` vShard, sharing `registry`.
fn leader(
    registry: &Arc<CalvinCompletionRegistry>,
) -> (Scheduler, tempfile::TempDir, CoreChannelDataSide) {
    let (mut scheduler, dir, data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), Arc::clone(registry));
    lead_data_group(&mut scheduler);
    (scheduler, dir, data_side)
}

/// The Calvin plans on the Data Plane side, in arrival order. Drains
/// the request ring.
fn requests(data_side: &mut CoreChannelDataSide) -> Vec<PhysicalPlan> {
    let mut plans = Vec::new();
    while let Ok(request) = data_side.request_rx.try_pop() {
        plans.push(request.inner.plan);
    }
    plans
}

fn is_stage(plan: &PhysicalPlan, txn_id: TxnId) -> bool {
    matches!(
        plan,
        PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic { epoch, position, .. })
            if *epoch == txn_id.epoch && *position == txn_id.position
    )
}

fn is_drop(plan: &PhysicalPlan, txn_id: TxnId) -> bool {
    *plan
        == PhysicalPlan::Meta(MetaOp::CalvinDrop {
            epoch: txn_id.epoch,
            position: txn_id.position,
        })
}

fn stage_failed() -> crate::bridge::envelope::Response {
    error_response(ErrorCode::Internal {
        detail: "stage failed on this core".to_string(),
    })
}

/// Store a COMMIT verdict for `txn_id`, as the sequencer log applies it.
fn commit_verdict(registry: &CalvinCompletionRegistry, txn_id: TxnId) {
    registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(txn_id.epoch, txn_id.position),
        VerdictOutcome::Commit,
    );
}

/// End the backoff of `txn_id`'s next restage now.
fn end_backoff(scheduler: &mut Scheduler, txn_id: TxnId) {
    let restage = scheduler
        .restages
        .get_mut(&txn_id)
        .expect("the txn waits for a restage");
    // no-determinism: test-only backoff end in the past.
    restage.due = Some(Instant::now() - Duration::from_millis(1));
}

fn restages(scheduler: &Scheduler) -> u64 {
    scheduler
        .shared
        .calvin
        .counters
        .stage_restages
        .load(Ordering::Relaxed)
}

/// A leader whose stage of a committed write slice failed: it stages the
/// slice again after the backoff, fails once more, then stages it and
/// commits. The resolve follows the normal commit path.
#[tokio::test]
async fn a_restage_that_succeeds_on_the_second_attempt_commits() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) = leader(&registry);
    scheduler.config.restage_backoff_ms = 60_000;
    let txn_id = TxnId::new(20, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_local_write_txn(20, 0))));
    assert!(requests(&mut data_side).iter().any(|p| is_stage(p, txn_id)));

    scheduler.resolve_staged_commit(txn_id, &stage_failed());
    commit_verdict(&registry, txn_id);
    scheduler.resume_on_verdict(txn_id, true);

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRestage)
    );
    assert!(
        requests(&mut data_side).iter().any(|p| is_drop(p, txn_id)),
        "the failed stage's state is discarded"
    );
    assert!(!scheduler.is_apply_halted());

    scheduler.restage_due();
    assert!(
        requests(&mut data_side).is_empty(),
        "nothing stages before the backoff ends"
    );
    assert!(scheduler.next_restage_at().is_some());

    end_backoff(&mut scheduler, txn_id);
    scheduler.restage_due();
    assert!(requests(&mut data_side).iter().any(|p| is_stage(p, txn_id)));
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Staged)
    );
    assert_eq!(restages(&scheduler), 1);

    // The second stage fails too. The known verdict holds it for the
    // next restage at once.
    scheduler.resolve_staged_commit(txn_id, &stage_failed());
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRestage)
    );
    assert_eq!(scheduler.restages.get(&txn_id).map(|r| r.attempts), Some(1));
    requests(&mut data_side);

    end_backoff(&mut scheduler, txn_id);
    scheduler.restage_due();
    assert!(requests(&mut data_side).iter().any(|p| is_stage(p, txn_id)));
    assert_eq!(restages(&scheduler), 2);

    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRedoResolve)
    );
    assert!(
        requests(&mut data_side).iter().any(|p| matches!(
            p,
            PhysicalPlan::Meta(MetaOp::CalvinResolve {
                epoch: 20,
                position: 0,
                ..
            })
        )),
        "the committed slice resolves its redo"
    );
    assert!(!scheduler.is_apply_halted());
    assert!(!scheduler.applied.is_applied(20, 0));
}

/// Once its restages run out, a leader that still cannot stage a
/// committed txn halts. The txn stays parked with its locks, unapplied.
#[tokio::test]
async fn a_spent_restage_bound_halts_unapplied() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) = leader(&registry);
    scheduler.config.restage_attempts = 1;
    let txn_id = TxnId::new(21, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_local_write_txn(21, 0))));
    commit_verdict(&registry, txn_id);
    scheduler.resolve_staged_commit(txn_id, &stage_failed());
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRestage)
    );

    end_backoff(&mut scheduler, txn_id);
    scheduler.restage_due();
    requests(&mut data_side);
    scheduler.resolve_staged_commit(txn_id, &stage_failed());

    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::LocalStageFailed)
    );
    let pending = scheduler
        .pending
        .get(&txn_id)
        .expect("the txn stays pending");
    assert_eq!(pending.commit_state, CommitState::AwaitingVerdict);
    assert_eq!(pending.verdict_deadline, None);
    assert!(scheduler.restages.is_empty());
    assert_eq!(restages(&scheduler), 1);
    assert!(!scheduler.applied.is_applied(21, 0));
    assert!(
        !requests(&mut data_side)
            .iter()
            .any(|p| matches!(p, PhysicalPlan::Meta(MetaOp::CalvinResolve { .. }))),
        "no resolve reaches the Data Plane"
    );
}

/// A committed txn whose collection this leader found superseded cannot
/// commit here. It halts at once, with no restage.
#[tokio::test]
async fn a_superseded_collection_halts_at_once() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) = leader(&registry);
    let txn_id = TxnId::new(22, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_local_write_txn(22, 0))));
    requests(&mut data_side);
    if let Some(pending) = scheduler.pending.get_mut(&txn_id) {
        pending.superseded = true;
    }
    commit_verdict(&registry, txn_id);

    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );

    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::LocalStageFailed)
    );
    assert!(scheduler.restages.is_empty());
    assert_eq!(restages(&scheduler), 0);
    assert!(
        requests(&mut data_side).is_empty(),
        "nothing is discarded or staged"
    );
}

/// An abort verdict for a txn this leader failed to stage drops it. No
/// restage follows.
#[tokio::test]
async fn an_abort_verdict_drops_without_restaging() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) = leader(&registry);
    let txn_id = TxnId::new(23, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_local_write_txn(23, 0))));
    requests(&mut data_side);
    scheduler.resolve_staged_commit(txn_id, &stage_failed());

    scheduler.resume_on_verdict(txn_id, false);

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingDrop)
    );
    assert!(requests(&mut data_side).iter().any(|p| is_drop(p, txn_id)));
    assert!(scheduler.restages.is_empty());
    assert_eq!(scheduler.next_restage_at(), None);
    assert_eq!(restages(&scheduler), 0);
    assert!(!scheduler.is_apply_halted());
}

/// A txn whose plans this leader rejected restages through the grant
/// path. The plans reject again, which spends the bound and halts.
#[tokio::test]
async fn a_rejected_plan_restages_through_the_grant_path() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) = leader(&registry);
    scheduler.config.restage_attempts = 1;
    let txn_id = TxnId::new(24, 0);
    let mut txn = make_local_write_txn(24, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).plans = vec![0xc1];
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );

    commit_verdict(&registry, txn_id);
    scheduler.resume_on_verdict(txn_id, true);
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRestage)
    );

    end_backoff(&mut scheduler, txn_id);
    scheduler.restage_due();

    assert_eq!(restages(&scheduler), 1);
    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::LocalStageFailed)
    );
    assert!(
        scheduler.pending.contains_key(&txn_id),
        "the rejected restage parks the txn again"
    );
}

/// A demoted leader holds a txn awaiting its restage `Following`, and
/// forgets the restage.
#[tokio::test]
async fn demotion_forgets_a_waiting_restage() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) = leader(&registry);
    let txn_id = TxnId::new(25, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_local_write_txn(25, 0))));
    commit_verdict(&registry, txn_id);
    scheduler.resolve_staged_commit(txn_id, &stage_failed());
    assert!(scheduler.restages.contains_key(&txn_id));

    step_down_from_data_group(&scheduler);
    scheduler.refresh_role();

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    assert!(scheduler.restages.is_empty());
    assert_eq!(scheduler.next_restage_at(), None);
}
