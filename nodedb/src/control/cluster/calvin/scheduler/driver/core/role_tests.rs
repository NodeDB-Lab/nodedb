use std::sync::Arc;

use nodedb_cluster::calvin::types::SchedulerInput;

use super::super::role_fixtures::{scheduler, staged_requests, validate_only_on};
use super::*;
use crate::bridge::envelope::Status;
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::elect_data_group_leader;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    redo_applied, staged_response,
};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

/// A replica that does not lead the data group holds a granted txn
/// `Following`. It stages nothing and owes no vote.
#[tokio::test]
async fn a_follower_grant_dispatches_nothing() {
    let (mut scheduler, _dir, mut data_side) = scheduler();
    let txn_id = TxnId::new(3, 0);

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(validate_only_on(3, 1))));

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    assert!(data_side.request_rx.try_pop().is_err(), "nothing staged");
    assert!(scheduler.owed.is_empty(), "a follower owes no vote");
    assert!(!scheduler.applied.is_applied(3, 0));
}

/// A node that won a term stages nothing until the term's no-op applied
/// here. Once it applied, the held txn stages.
#[tokio::test]
async fn a_new_leader_stages_nothing_before_the_commit_index_applies() {
    let (mut scheduler, _dir, mut data_side) = scheduler();
    let group_id = elect_data_group_leader(&scheduler);
    scheduler.refresh_role();
    assert!(!scheduler.role.is_leader(), "the gate stays closed");
    assert!(scheduler.role.awaits_term_start());
    let txn_id = TxnId::new(3, 0);

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(validate_only_on(3, 1))));
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    assert!(staged_requests(&mut data_side).is_empty());

    let term_start = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .term_start_index(group_id)
        .expect("the elected node names its term start");
    scheduler
        .shared
        .applied_index_watcher(group_id)
        .bump(term_start);
    scheduler.refresh_role();

    assert!(scheduler.role.is_leader(), "the gate opens");
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Staged)
    );
    assert_eq!(staged_requests(&mut data_side), vec![(3, 0)]);
}

/// A redo of an earlier term reports its install before the applied
/// index passes the term start. The new leader handles that report
/// before it stages, so the txn's position is applied and nothing stages.
#[tokio::test]
async fn a_new_leader_stages_no_txn_whose_install_report_waits() {
    let (mut scheduler, _dir, mut data_side) = scheduler();
    let group_id = elect_data_group_leader(&scheduler);
    let txn_id = TxnId::new(3, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(validate_only_on(3, 1))));
    scheduler.refresh_role();
    assert!(staged_requests(&mut data_side).is_empty());

    let inbox = Arc::clone(scheduler.inbox.inbox());
    inbox
        .push(
            txn_id.epoch,
            txn_id.position,
            redo_applied(staged_response(Status::Ok, None)),
        )
        .await;
    let term_start = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .term_start_index(group_id)
        .expect("the elected node names its term start");
    scheduler
        .shared
        .applied_index_watcher(group_id)
        .bump(term_start);
    scheduler.refresh_role();

    assert!(scheduler.role.is_leader(), "the gate opens");
    assert!(
        staged_requests(&mut data_side).is_empty(),
        "the applied txn stages nothing"
    );
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.applied.is_applied(3, 0));
}

/// A write the gate admitted with no lock table holds the stage gate
/// closed until it landed and its index applied.
#[tokio::test]
async fn a_new_scheduler_stages_nothing_before_earlier_unheld_writes_applied() {
    let (mut scheduler, _dir, mut data_side) = scheduler();
    let tickets = Arc::clone(&scheduler.shared.calvin.admission_tickets);
    let write = tickets.open(scheduler.vshard_id);
    scheduler.role = StageGate::fenced(tickets.start_fence(scheduler.vshard_id));

    let group_id = elect_data_group_leader(&scheduler);
    let term_start = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .term_start_index(group_id)
        .expect("the elected node names its term start");
    let watcher = scheduler.shared.applied_index_watcher(group_id);
    watcher.bump(term_start);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(validate_only_on(3, 1))));

    scheduler.refresh_role();
    assert!(!scheduler.role.is_leader(), "the write has not landed");
    assert!(staged_requests(&mut data_side).is_empty());

    let landed_at = term_start + 5;
    write.landed(group_id, landed_at);
    scheduler.refresh_role();
    assert!(!scheduler.role.is_leader(), "the write has not applied");
    assert!(staged_requests(&mut data_side).is_empty());

    watcher.bump(landed_at);
    scheduler.refresh_role();
    assert!(scheduler.role.is_leader(), "the gate opens");
    assert_eq!(staged_requests(&mut data_side), vec![(3, 0)]);
}
