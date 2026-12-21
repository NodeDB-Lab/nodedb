use nodedb_cluster::calvin::types::SchedulerInput;

use super::super::role_fixtures::{dropped, scheduler, staged_requests, validate_only_on};
use super::*;
use crate::bridge::envelope::{StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    lead_data_group, step_down_from_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::staged_response;

/// Promotion stages every `Following` txn, in sequencer order.
#[tokio::test]
async fn promotion_stages_following_txns_in_sequencer_order() {
    let (mut scheduler, _dir, mut data_side) = scheduler();
    for (epoch, surrogate) in [(3, 1), (4, 2), (5, 3)] {
        scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(validate_only_on(
            epoch, surrogate,
        ))));
    }
    assert!(staged_requests(&mut data_side).is_empty());

    lead_data_group(&mut scheduler);

    assert_eq!(
        staged_requests(&mut data_side),
        vec![(3, 0), (4, 0), (5, 0)]
    );
    for epoch in [3, 4, 5] {
        assert_eq!(
            scheduler
                .pending
                .get(&TxnId::new(epoch, 0))
                .map(|p| p.commit_state),
            Some(CommitState::Staged)
        );
    }
}

/// Demotion discards what the leader staged, drops its owed vote, and
/// holds the txn `Following` with its locks.
#[tokio::test]
async fn demotion_drops_staged_state_and_owed_votes() {
    let (mut scheduler, _dir, mut data_side) = scheduler();
    lead_data_group(&mut scheduler);
    let txn_id = TxnId::new(3, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(validate_only_on(3, 1))));
    assert_eq!(staged_requests(&mut data_side), vec![(3, 0)]);
    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );
    assert!(scheduler.owed.contains_key(&(txn_id, OwedKind::Vote)));

    step_down_from_data_group(&scheduler);
    scheduler.refresh_role();

    assert!(!scheduler.role.is_leader());
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    assert!(
        !scheduler.owed.contains_key(&(txn_id, OwedKind::Vote)),
        "a demoted node keeps no vote owed"
    );
    assert!(
        dropped(&mut data_side, txn_id),
        "the staged state is dropped"
    );
    assert!(!scheduler.applied.is_applied(3, 0));
    let blocked = validate_only_on(4, 1);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(blocked)));
    assert!(
        scheduler.blocked.contains_key(&TxnId::new(4, 0)),
        "the held txn keeps its locks"
    );
}
