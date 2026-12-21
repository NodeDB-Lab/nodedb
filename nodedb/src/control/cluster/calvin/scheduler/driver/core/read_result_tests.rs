use std::collections::BTreeMap;

use nodedb_cluster::calvin::types::{DependentReadSpec, SchedulerInput, SequencedTxn};
use nodedb_cluster::calvin::{
    AbortReason, CalvinCompletionRegistry, SequencerEntry, VerdictOutcome,
};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::{MetaOp, PassiveReadKeyId};
use nodedb_types::{QualifiedCollection, Value};

use super::*;
use crate::bridge::dispatch::CoreChannelDataSide;
use crate::control::cluster::calvin::scheduler::BarrierEvent;
use crate::control::cluster::calvin::scheduler::driver::core::process::LedgerMark;
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    CapturingProposer, lead_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, test_coll_vshard,
};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;

/// The passive vShard of every test txn: not the scheduler's own.
const PASSIVE: u32 = 9;

fn row() -> PassiveReadKeyId {
    PassiveReadKeyId::kv(
        QualifiedCollection::from_stored(nodedb_types::DatabaseId::DEFAULT, "items".to_owned())
            .expect("bare name"),
        b"alice:sword".to_vec(),
    )
}

/// A dependent txn that writes `test_coll` and reads `row()` on
/// [`PASSIVE`], whose coordinator read `expected` for it.
fn dependent_txn(epoch: u64, expected: Option<&[u8]>) -> SequencedTxn {
    let mut txn = make_local_write_txn(epoch, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).dependent_reads = Some(DependentReadSpec {
        passive_reads: BTreeMap::from([(PASSIVE, Vec::new())]),
        expected: BTreeMap::from([(row(), expected.map(<[u8]>::to_vec))]),
    });
    std::sync::Arc::make_mut(&mut txn.tx_class)
        .restore_derived()
        .expect("a derivable class");
    txn
}

fn read(value: &[u8]) -> BarrierEvent {
    BarrierEvent::Read {
        passive_vshard: PASSIVE,
        values: vec![(row(), Value::Bytes(value.to_vec()))],
    }
}

/// A scheduler on the `test_coll` vShard with a capturing proposer. Not
/// a leader until the test makes it one.
fn scheduler() -> (
    Scheduler,
    tempfile::TempDir,
    CoreChannelDataSide,
    Arc<CapturingProposer>,
    Arc<CalvinCompletionRegistry>,
) {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, dir, data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), Arc::clone(&registry));
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    (scheduler, dir, data_side, proposer, registry)
}

fn buffer(scheduler: &Scheduler, epoch: u64, event: BarrierEvent) {
    scheduler
        .read_results
        .push(TxnId::new(epoch, 0), event, 64, true);
}

fn grant(scheduler: &mut Scheduler, txn: SequencedTxn) {
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
}

/// Whether the Data Plane received the active stage of `(epoch, 0)`.
fn staged_active(data_side: &mut CoreChannelDataSide, epoch: u64) -> bool {
    let mut staged = false;
    while let Ok(request) = data_side.request_rx.try_pop() {
        staged |= matches!(
            request.inner.plan,
            PhysicalPlan::Meta(MetaOp::CalvinExecuteActive { epoch: e, position: 0, .. })
                if e == epoch
        );
    }
    staged
}

fn abort_votes(proposer: &CapturingProposer) -> Vec<AbortReason> {
    proposer
        .accepted()
        .into_iter()
        .filter_map(|entry| match entry {
            SequencerEntry::AbortVote { reason, .. } => Some(reason),
            _ => None,
        })
        .collect()
}

/// A read result the log applied before this node granted the txn waits
/// in the buffer. The grant opens the barrier from it, and the active
/// slice stages at once.
#[tokio::test]
async fn a_result_buffered_before_the_grant_completes_the_barrier() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    buffer(&scheduler, 50, read(b"v1"));

    grant(&mut scheduler, dependent_txn(50, Some(b"v1")));

    assert!(staged_active(&mut data_side, 50));
    assert!(scheduler.dependent_barrier.is_empty());
    assert_eq!(scheduler.read_results.waiting_txns(), 0);
    assert_eq!(
        scheduler
            .pending
            .get(&TxnId::new(50, 0))
            .map(|p| p.commit_state),
        Some(CommitState::Staged)
    );
    assert!(abort_votes(&proposer).is_empty());
}

/// A restarted node finds a txn's result in its stored row alone. The
/// grant opens the barrier from the row, the active slice stages, and
/// the txn's finish removes the row.
#[tokio::test]
async fn a_stored_result_completes_the_barrier_after_a_restart() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    let txn_id = TxnId::new(51, 0);
    let catalog = scheduler.shared.credentials.catalog();
    barrier_store::save_event(catalog, scheduler.vshard_id, txn_id, &read(b"v1"))
        .expect("store the result");
    scheduler.read_results.mark_stored([txn_id]);

    grant(&mut scheduler, dependent_txn(51, Some(b"v1")));

    assert!(staged_active(&mut data_side, 51));
    assert!(scheduler.dependent_barrier.is_empty());
    assert_eq!(scheduler.read_results.waiting_txns(), 0);
    assert!(abort_votes(&proposer).is_empty());

    let lock_owner = scheduler
        .pending
        .get(&txn_id)
        .map(|pending| pending.lock_owner)
        .expect("the staged txn is pending");
    scheduler.release_and_mark_applied(txn_id, lock_owner, LedgerMark::ByApply);
    assert!(
        scheduler
            .shared
            .credentials
            .catalog()
            .load_calvin_barrier_log(scheduler.vshard_id, 51, 0)
            .expect("load")
            .is_none(),
        "the finished txn's row is removed"
    );
}

/// A result pushed while the barrier is open completes it on the drain.
#[tokio::test]
async fn a_result_after_the_grant_completes_the_open_barrier() {
    let (mut scheduler, _dir, mut data_side, _proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    grant(&mut scheduler, dependent_txn(51, Some(b"v1")));
    assert!(scheduler.dependent_barrier.contains_key(&TxnId::new(51, 0)));

    buffer(&scheduler, 51, read(b"v1"));
    scheduler.drain_read_results();

    assert!(staged_active(&mut data_side, 51));
    assert!(scheduler.dependent_barrier.is_empty());
}

/// The timeout entry above every result changes nothing: the barrier
/// completed in the log first.
#[tokio::test]
async fn a_timeout_after_every_result_is_ignored() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    buffer(&scheduler, 52, read(b"v1"));
    buffer(&scheduler, 52, BarrierEvent::Timeout);

    grant(&mut scheduler, dependent_txn(52, Some(b"v1")));

    assert!(staged_active(&mut data_side, 52));
    assert!(abort_votes(&proposer).is_empty());
}

/// A timeout entry below a result times the barrier out: the leader
/// votes abort, and the late result does not count.
#[tokio::test]
async fn a_timeout_before_the_result_votes_abort() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    grant(&mut scheduler, dependent_txn(53, Some(b"v1")));

    buffer(&scheduler, 53, BarrierEvent::Timeout);
    buffer(&scheduler, 53, read(b"v1"));
    scheduler.drain_read_results();

    assert!(!staged_active(&mut data_side, 53));
    assert_eq!(
        scheduler
            .pending
            .get(&TxnId::new(53, 0))
            .map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );
    assert_eq!(abort_votes(&proposer), vec![AbortReason::ParticipantError]);
    assert!(!scheduler.applied.is_applied(53, 0));
}

/// A value that moved since the coordinator read it votes
/// `PredictionDrift` and stages nothing.
#[tokio::test]
async fn a_moved_value_votes_prediction_drift() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    buffer(&scheduler, 54, read(b"v2"));

    grant(&mut scheduler, dependent_txn(54, Some(b"v1")));

    assert!(!staged_active(&mut data_side, 54));
    assert_eq!(abort_votes(&proposer), vec![AbortReason::PredictionDrift]);
}

/// A passive vShard's refused read ends the barrier at once: the
/// leader votes abort with no refusal of its own, stages nothing, and a
/// later result of that vShard does not count.
#[tokio::test]
async fn a_refused_read_votes_abort_at_once() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    grant(&mut scheduler, dependent_txn(60, Some(b"v1")));
    assert!(scheduler.dependent_barrier.contains_key(&TxnId::new(60, 0)));

    buffer(
        &scheduler,
        60,
        BarrierEvent::ReadRefused {
            passive_vshard: PASSIVE,
        },
    );
    buffer(&scheduler, 60, read(b"v1"));
    scheduler.drain_read_results();

    assert!(scheduler.dependent_barrier.is_empty());
    assert!(!staged_active(&mut data_side, 60));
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

/// A follower holds the log of a dependent txn its leader committed. The
/// result reached the follower before its grant, and the follower waited
/// past any timeout of its own. Promoted, it opens the barrier from the
/// log, stages the slice, and neither votes abort nor halts.
#[tokio::test]
async fn a_promoted_follower_stages_the_committed_txn_without_halting() {
    let (mut scheduler, _dir, mut data_side, proposer, registry) = scheduler();
    scheduler.config.dependent_read_passive_timeout_ms = 20;
    buffer(&scheduler, 55, read(b"v1"));
    grant(&mut scheduler, dependent_txn(55, Some(b"v1")));
    let txn_id = TxnId::new(55, 0);
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    // The earlier leader voted commit and the verdict is stored.
    registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(55, 0),
        VerdictOutcome::Commit,
    );
    scheduler.resume_on_verdict(txn_id, true);
    // The leader's barrier timeout passes on the follower's clock.
    // no-determinism: test-only pause past the configured timeout.
    tokio::time::sleep(scheduler.config.passive_timeout()).await;

    lead_data_group(&mut scheduler);

    assert!(staged_active(&mut data_side, 55));
    assert!(scheduler.apply_halt().is_none());
    assert!(abort_votes(&proposer).is_empty());
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Staged)
    );
}

/// A follower whose log timed the barrier out votes abort once
/// promoted: the decision the earlier leader reached from the same log.
#[tokio::test]
async fn a_promoted_follower_decides_a_logged_timeout_alike() {
    let (mut scheduler, _dir, mut data_side, proposer, _registry) = scheduler();
    grant(&mut scheduler, dependent_txn(56, Some(b"v1")));
    buffer(&scheduler, 56, BarrierEvent::Timeout);
    scheduler.drain_read_results();
    buffer(&scheduler, 56, read(b"v1"));
    scheduler.drain_read_results();

    lead_data_group(&mut scheduler);

    assert!(!staged_active(&mut data_side, 56));
    assert_eq!(abort_votes(&proposer), vec![AbortReason::ParticipantError]);
}

/// An abort verdict ends an open barrier: the txn drops with no stage.
#[tokio::test]
async fn an_abort_verdict_ends_an_open_barrier() {
    let (mut scheduler, _dir, mut data_side, _proposer, registry) = scheduler();
    lead_data_group(&mut scheduler);
    grant(&mut scheduler, dependent_txn(57, Some(b"v1")));
    let txn_id = TxnId::new(57, 0);
    registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(57, 0),
        VerdictOutcome::Abort(AbortReason::ParticipantError.into()),
    );

    scheduler.resume_on_verdict(txn_id, false);

    assert!(scheduler.dependent_barrier.is_empty());
    assert!(!staged_active(&mut data_side, 57));
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingDrop)
    );
}

/// The leader proposes the barrier's timeout entry once its timeout
/// passes, and decides nothing until the entry applies.
#[tokio::test]
async fn the_leader_proposes_a_due_timeout_and_waits_for_the_log() {
    let (mut scheduler, _dir, _data_side, proposer, _registry) = scheduler();
    lead_data_group(&mut scheduler);
    grant(&mut scheduler, dependent_txn(58, Some(b"v1")));
    let txn_id = TxnId::new(58, 0);
    let group_id = {
        let mr = scheduler
            .multi_raft
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        mr.routing()
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .group_for_vshard(scheduler.vshard_id)
            .expect("routed vShard")
    };
    let term_start = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .term_start_index(group_id)
        .expect("term start");
    if let Some(barrier) = scheduler.dependent_barrier.get_mut(&txn_id) {
        // no-determinism: test-only deadline already passed.
        barrier.timeout_due = std::time::Instant::now() - std::time::Duration::from_millis(1);
    }

    scheduler.propose_due_read_timeouts();

    assert!(
        scheduler
            .multi_raft
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .log_term_at(group_id, term_start + 1)
            .is_some(),
        "the timeout entry is in the group's log"
    );
    let barrier = scheduler
        .dependent_barrier
        .get(&txn_id)
        .expect("the barrier stays open until the entry applies");
    assert!(barrier.timeout_due > std::time::Instant::now());
    assert!(abort_votes(&proposer).is_empty());
}

/// A stopping scheduler hands the log of an unfinished txn back to the
/// buffer for the next scheduler of the vShard.
#[tokio::test]
async fn a_stopping_scheduler_hands_its_logs_back() {
    let (mut scheduler, _dir, _data_side, _proposer, _registry) = scheduler();
    grant(&mut scheduler, dependent_txn(59, Some(b"v1")));
    buffer(&scheduler, 59, read(b"v1"));
    scheduler.drain_read_results();
    assert_eq!(scheduler.read_results.waiting_txns(), 0);

    scheduler.return_barrier_logs();

    assert_eq!(scheduler.read_results.waiting_txns(), 1);
    assert!(scheduler.barrier_logs.is_empty());
}
