use super::super::super::types::CommitState;
use super::*;
use crate::bridge::envelope::{ErrorCode, Payload};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    error_response, make_local_write_txn, pins_for, scheduler_with_pending, staged_response,
};

/// A resolve that returns an error under a COMMIT verdict holds the txn
/// unapplied and halts: skipping it will tear the committed txn.
#[tokio::test]
async fn resolve_error_response_holds_committed_txn_unapplied() {
    let txn_id = TxnId::new(8, 0);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingRedoResolve);

    scheduler.finish_redo_resolve(
        txn_id,
        error_response(ErrorCode::Internal {
            detail: "resolve failed".to_string(),
        }),
    );

    assert!(!scheduler.applied.is_applied(8, 0));
    assert!(scheduler.pending.contains_key(&txn_id));
    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::ResolveFailed)
    );
    assert!(scheduler.shared.sequencer_halt.apply_halt().is_halted());
}

/// A resolve whose redo record does not decode holds the txn unapplied
/// and halts.
#[tokio::test]
async fn undecodable_resolve_payload_holds_committed_txn_unapplied() {
    let txn_id = TxnId::new(8, 0);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingRedoResolve);
    let mut response = staged_response(Status::Ok, None);
    response.payload = Payload::from_vec(vec![0xff, 0x00, 0x13]);

    scheduler.finish_redo_resolve(txn_id, response);

    assert!(!scheduler.applied.is_applied(8, 0));
    assert!(scheduler.pending.contains_key(&txn_id));
    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::ResolveFailed)
    );
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingRedoResolve),
        "no redo is proposed"
    );
}

/// The owed redo carries the slice's pins: the class's pins filtered to
/// what the slice writes, and the CRS pin. Its apply plan hands them to
/// every replica's install.
#[tokio::test]
async fn the_owed_redo_carries_the_slice_pins() {
    let txn_id = TxnId::new(8, 0);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingRedoResolve);
    let mut txn = make_local_write_txn(8, 0);
    let class_pins =
        zerompk::to_msgpack_vec(&pins_for(&["other", "test_coll"])).expect("encode pins");
    std::sync::Arc::make_mut(&mut txn.tx_class).set_config_pins(class_pins.into());
    let local = super::super::super::helpers::decode_plans(txn.plans()).expect("plans");
    let pins = super::super::dispatch::slice_pins::slice_pins(&txn.tx_class, &local).expect("pins");
    let pending = scheduler.pending.get_mut(&txn_id).expect("pending");
    pending.scope.pins = std::sync::Arc::clone(&pins);

    let owed = scheduler
        .owed_redo(
            txn_id,
            nodedb_physical::physical_plan::CalvinReplySpec::Count(vec![1]),
        )
        .expect("owed redo");

    let names: Vec<&str> = owed
        .payload
        .pins
        .configs
        .iter()
        .map(|pin| pin.key.collection.as_str())
        .collect();
    assert_eq!(names, vec!["test_coll"]);
    assert!(owed.payload.pins.pinned(), "the CRS pin rides along");
    match owed.payload.apply_plan().expect("apply plan") {
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo { pins: carried, .. }) => {
            assert_eq!(carried, *pins);
        }
        other => panic!("apply plan must be ApplyTransactionRedo, got {other:?}"),
    }
}
