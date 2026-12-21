use super::*;
use crate::bridge::envelope::ErrorCode;
use crate::control::cluster::calvin::scheduler::driver::core::owed::OwedKind;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    error_response, scheduler_with_pending, staged_response,
};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;

/// A drop that answers `Ok` completes the txn and owes its ack.
#[tokio::test]
async fn an_answered_drop_completes_the_txn_and_owes_its_ack() {
    let txn_id = TxnId::new(9, 1);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingDrop);

    scheduler.finish_drop(txn_id, &staged_response(Status::Ok, None));

    assert!(scheduler.applied.is_applied(9, 1));
    assert!(scheduler.ledger.is_applied(9, 1), "no log entry marks it");
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(
        scheduler
            .owed
            .contains_key(&(txn_id, OwedKind::CompletionAck))
    );
}

/// A drop that returns an error still completes the txn and owes its
/// ack: no replica writes a txn that ends with no log entry.
#[tokio::test]
async fn a_drop_error_still_completes_the_txn() {
    let txn_id = TxnId::new(9, 2);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingDrop);

    scheduler.finish_drop(
        txn_id,
        &error_response(ErrorCode::Internal {
            detail: "core failed".to_string(),
        }),
    );

    assert!(scheduler.applied.is_applied(9, 2));
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(!scheduler.is_apply_halted());
    assert!(
        scheduler
            .owed
            .contains_key(&(txn_id, OwedKind::CompletionAck))
    );
}
