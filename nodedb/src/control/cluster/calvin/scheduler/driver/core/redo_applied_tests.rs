use std::time::Duration;

use nodedb_cluster::calvin::CalvinCompletionRegistry;
use nodedb_cluster::calvin::types::SchedulerInput;

use super::*;
use crate::bridge::envelope::Status;
use crate::control::cluster::calvin::scheduler::driver::core::halt::HaltReason;
use crate::control::cluster::calvin::scheduler::driver::core::owed::OwedKind;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_sequenced_txn, redo_applied, scheduler_with_pending,
    spawn_scheduler_loop, staged_response, test_coll_vshard,
};

/// The installed slice's reply.
fn reply() -> Response {
    staged_response(Status::Ok, None)
}

/// A follower's held txn whose redo installed completes: it owes its
/// ack, releases its locks, and marks its position applied. The txn
/// waiting on its locks runs.
#[tokio::test]
async fn redo_applied_releases_locks_and_owes_the_ack() {
    let (mut scheduler, _dir, _data_side) = build_test_scheduler_with_data_side(
        test_coll_vshard(),
        CalvinCompletionRegistry::new_detached(),
    );
    let txn_id = TxnId::new(3, 0);
    let next = TxnId::new(4, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_sequenced_txn(3, 0))));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_sequenced_txn(4, 0))));
    assert!(scheduler.blocked.contains_key(&next), "the same key waits");

    scheduler.handle_calvin_apply_event(txn_id, redo_applied(reply()));

    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.applied.is_applied(3, 0));
    assert!(
        scheduler
            .owed
            .contains_key(&(txn_id, OwedKind::CompletionAck))
    );
    assert!(!scheduler.blocked.contains_key(&next));
    assert!(
        scheduler.pending.contains_key(&next),
        "the freed locks grant the next txn"
    );
    assert!(!scheduler.is_apply_halted());
}

/// The log ran ahead of the sequencer fan-out: the redo installed before
/// this scheduler saw the txn. Its position is applied and its ack owed,
/// and the input is skipped when it arrives.
#[tokio::test]
async fn redo_applied_before_the_input_skips_the_input() {
    let (mut scheduler, _dir, _data_side) = build_test_scheduler_with_data_side(
        test_coll_vshard(),
        CalvinCompletionRegistry::new_detached(),
    );
    let txn_id = TxnId::new(3, 0);

    scheduler.handle_calvin_apply_event(txn_id, redo_applied(reply()));
    assert!(scheduler.applied.is_applied(3, 0));
    assert!(
        scheduler
            .owed
            .contains_key(&(txn_id, OwedKind::CompletionAck))
    );

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_sequenced_txn(3, 0))));
    assert!(
        !scheduler.pending.contains_key(&txn_id),
        "the input is skipped"
    );
    assert!(!scheduler.blocked.contains_key(&txn_id));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_sequenced_txn(4, 0))));
    assert!(
        scheduler.pending.contains_key(&TxnId::new(4, 0)),
        "the skipped input took no lock"
    );
}

/// A redo every replica refused for good halts the scheduler. The txn
/// keeps its locks and its position stays unapplied.
#[tokio::test]
async fn redo_refused_halts() {
    let txn_id = TxnId::new(5, 1);
    let (mut scheduler, _dir) =
        scheduler_with_pending(txn_id, CommitState::AwaitingRedoApply { proposed: None });

    scheduler.handle_calvin_apply_event(
        txn_id,
        CalvinApplyEvent::RedoRefused {
            error: "constraint".to_string(),
        },
    );

    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::RedoInstallRefused)
    );
    assert!(scheduler.pending.contains_key(&txn_id));
    assert!(!scheduler.applied.is_applied(5, 1));
}

/// A halted scheduler still drains its inbox, so the apply loop never
/// waits on it.
#[tokio::test]
async fn a_halted_scheduler_still_drains_the_inbox() {
    let txn_id = TxnId::new(5, 1);
    let (mut scheduler, _dir) =
        scheduler_with_pending(txn_id, CommitState::AwaitingRedoApply { proposed: None });
    scheduler.handle_calvin_apply_event(
        txn_id,
        CalvinApplyEvent::RedoNotApplied {
            error: "fsync".to_string(),
        },
    );
    assert!(scheduler.is_apply_halted());
    let inbox = std::sync::Arc::clone(scheduler.inbox.inbox());

    let running = spawn_scheduler_loop(scheduler);
    inbox
        .push(
            6,
            0,
            CalvinApplyEvent::RedoNotApplied {
                error: "fsync".to_string(),
            },
        )
        .await;
    let drained = tokio::time::timeout(Duration::from_secs(5), async {
        while inbox.waiting() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    running.stop().await;

    assert!(drained.is_ok(), "the halted scheduler drains its inbox");
}
