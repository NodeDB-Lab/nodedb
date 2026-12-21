use std::sync::Arc;

use nodedb_cluster::calvin::CalvinCompletionRegistry;
use nodedb_cluster::calvin::types::SchedulerInput;
use nodedb_types::TenantId;

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::halt::HaltReason;
use crate::control::cluster::calvin::scheduler::driver::core::intake::IntakeClosure;
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::lead_data_group;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    begin_data_plane_drain, build_test_scheduler_with_data_side, fill_tenant_inflight,
    make_validate_only_txn, test_coll_vshard,
};

/// A stage refused because the Data Plane drains stays pending and
/// unapplied, keeps its locks, and closes intake. Shutdown sets no node
/// marker.
#[tokio::test]
async fn stage_refused_while_draining_is_held_unapplied_without_node_marker() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    begin_data_plane_drain(&scheduler.shared);
    let txn_id = TxnId::new(3, 0);

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))));

    assert!(
        !scheduler.applied.is_applied(3, 0),
        "a terminal refusal must not mark the position applied"
    );
    assert!(
        scheduler.pending.contains_key(&txn_id),
        "the refused txn keeps its pending entry"
    );
    assert!(
        scheduler.blocked.contains_key(&TxnId::new(4, 0)),
        "the refused txn keeps its key locks"
    );
    assert_eq!(
        scheduler.apply_halt().map(|h| h.reason),
        Some(HaltReason::Draining)
    );
    assert_eq!(scheduler.intake_closure(), Some(IntakeClosure::ApplyHalted));
    assert!(
        !scheduler.shared.sequencer_halt.apply_halt().is_halted(),
        "a shutdown halt sets no node marker"
    );
}

/// A parked stage whose re-send is refused terminally stays pending and
/// unapplied, and the scheduler stops re-sending.
#[tokio::test]
async fn parked_stage_refused_terminally_on_resend_is_held_unapplied() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    let shared = Arc::clone(&scheduler.shared);
    fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));
    let txn_id = TxnId::new(3, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));
    assert!(scheduler.has_deferred_dispatch(), "the stage parks");

    begin_data_plane_drain(&shared);
    scheduler.redispatch_deferred();

    assert!(!scheduler.applied.is_applied(3, 0));
    assert!(scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.is_apply_halted());
    assert!(!scheduler.resends_deferred());
}
