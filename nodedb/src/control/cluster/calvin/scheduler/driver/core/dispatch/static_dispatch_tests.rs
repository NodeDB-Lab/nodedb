use std::sync::Arc;

use nodedb_cluster::calvin::{AbortReason, CalvinCompletionRegistry, SequencerEntry};

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    CapturingProposer, lead_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, test_coll_vshard,
};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;

/// The static stage request carries the slice's pins: the pin of the
/// collection it writes, and the CRS pin. The pending scope holds the
/// same pins for the resolve and the redo.
#[tokio::test]
async fn the_stage_request_carries_the_slice_pins() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let txn_id = TxnId::new(5, 0);

    scheduler.dispatch_txn(make_local_write_txn(5, 0), txn_id, txn_id);

    let mut stage = None;
    while let Ok(request) = data_side.request_rx.try_pop() {
        if matches!(
            request.inner.plan,
            PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic { .. })
        ) {
            stage = Some(request.inner);
        }
    }
    let stage = stage.expect("the stage reaches the Data Plane");
    let pins = stage.config_pins.expect("the stage carries pins");
    let names: Vec<&str> = pins
        .configs
        .iter()
        .map(|pin| pin.key.collection.as_str())
        .collect();
    assert_eq!(names, vec!["test_coll"]);
    assert!(pins.pinned());
    assert_eq!(
        scheduler
            .pending
            .get(&txn_id)
            .map(|pending| Arc::clone(&pending.scope.pins)),
        Some(pins)
    );
}

/// A write slice of a class that carries no pins is malformed. The
/// leader rejects its plans and votes abort, and nothing stages.
#[tokio::test]
async fn a_write_slice_of_an_unpinned_class_is_rejected() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    lead_data_group(&mut scheduler);
    let txn_id = TxnId::new(6, 0);
    let mut txn = make_local_write_txn(6, 0);
    Arc::make_mut(&mut txn.tx_class).set_config_pins(nodedb_types::WireBytes::default());

    scheduler.dispatch_txn(txn, txn_id, txn_id);

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );
    assert!(proposer.accepted().contains(&SequencerEntry::AbortVote {
        epoch: 6,
        position: 0,
        vshard: test_coll_vshard(),
        reason: AbortReason::PlanRejected,
        refusal: None,
    }));
    while let Ok(request) = data_side.request_rx.try_pop() {
        assert!(
            !matches!(
                request.inner.plan,
                PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic { .. })
            ),
            "an unpinned write slice never stages"
        );
    }
}
