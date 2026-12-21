use nodedb_cluster::calvin::types::SchedulerInput;

use super::super::intake::IntakeClosure;
use super::super::test_support::{build_test_scheduler, make_sequenced_txn};
use super::*;
use crate::control::cluster::calvin::scheduler::lock_manager::{AcquireOutcome, TxnId};

/// A txn planned against a catalog this node has not applied yet waits,
/// and closes intake behind it. Once the metadata apply reaches its
/// floor, the txn runs. The metadata watcher bumps only after the
/// applier returned, so the collection's creation, storage clear
/// included, is done by then.
#[tokio::test]
async fn a_txn_waits_for_its_metadata_floor_and_runs_once_reached() {
    let (mut scheduler, _dir) = build_test_scheduler(0);
    let watcher = scheduler.shared.applied_index_watcher(METADATA_GROUP_ID);
    let floor = watcher.current() + 3;
    let mut txn = make_sequenced_txn(1, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).metadata_floor = floor;

    // A conflicting holder on the txn's key: once it runs, it blocks
    // instead of dispatching to a Data Plane this test does not run.
    let keys = crate::control::cluster::calvin::scheduler::driver::helpers::expand_rw_set(
        &txn,
        crate::control::cluster::calvin::scheduler::driver::helpers::LockSite::On(
            scheduler.vshard_id,
        ),
    );
    {
        let mut lm = scheduler
            .lock_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        assert_eq!(
            lm.acquire(TxnId::new(u64::MAX, 0), keys).outcome,
            AcquireOutcome::Ready
        );
    }

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    assert!(scheduler.holds_for_metadata());
    assert_eq!(
        scheduler.intake_closure(),
        Some(IntakeClosure::MetadataCatchUp),
        "later input waits behind the held txn"
    );
    assert!(scheduler.blocked.is_empty() && scheduler.pending.is_empty());

    scheduler.resume_metadata_hold();
    assert!(
        scheduler.holds_for_metadata(),
        "the txn keeps waiting below its floor"
    );

    watcher.bump(floor);
    scheduler.resume_metadata_hold();
    assert!(!scheduler.holds_for_metadata());
    assert!(
        scheduler.blocked.contains_key(&TxnId::new(1, 0)),
        "the released txn runs"
    );
    assert_eq!(scheduler.intake_closure(), None);
}

/// A metadata group that left this node ends the hold: the scheduler
/// halts with the txn unapplied, and intake stays closed.
#[tokio::test]
async fn a_gone_metadata_group_halts_the_held_txn() {
    let (mut scheduler, _dir) = build_test_scheduler(0);
    let watcher = scheduler.shared.applied_index_watcher(METADATA_GROUP_ID);
    let mut txn = make_sequenced_txn(1, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).metadata_floor = watcher.current() + 3;

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    assert!(scheduler.holds_for_metadata());

    watcher.close();
    scheduler.resume_metadata_hold();
    assert!(!scheduler.holds_for_metadata(), "the hold ended");
    assert!(scheduler.is_apply_halted());
    let halt = scheduler.apply_halt().expect("the scheduler halted");
    assert_eq!(halt.reason, HaltReason::MetadataGroupGone);
    assert_eq!(scheduler.intake_closure(), Some(IntakeClosure::ApplyHalted));
    assert!(
        scheduler.blocked.is_empty() && scheduler.pending.is_empty(),
        "the txn never ran on this replica"
    );
}

/// A class with no floor never waits.
#[tokio::test]
async fn a_txn_without_a_floor_runs_at_once() {
    let (scheduler, _dir) = build_test_scheduler(0);
    let txn = make_sequenced_txn(1, 0);
    assert_eq!(txn.tx_class.metadata_floor, 0);
    assert!(!scheduler.metadata_floor_unreached(&txn));
}
