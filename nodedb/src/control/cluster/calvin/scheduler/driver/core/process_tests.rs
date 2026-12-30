use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use nodedb_cluster::calvin::CalvinCompletionRegistry;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::MetaOp;
use nodedb_types::TenantId;

use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::lead_data_group;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    await_data_plane_request, build_test_scheduler, build_test_scheduler_with_data_side,
    fill_tenant_inflight, make_sequenced_txn, make_validate_only_txn, release_filler,
    spawn_scheduler_loop, test_coll_vshard,
};

/// A refused stage dispatch leaves the txn unapplied and publishes no
/// watermark for its epoch.
#[tokio::test]
async fn stage_dispatch_refused_at_capacity_leaves_txn_unapplied() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    let shared = Arc::clone(&scheduler.shared);
    fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));
    let watermark_before = shared.calvin.last_applied_epoch.load(Ordering::Acquire);

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));

    assert!(
        !scheduler.applied.is_applied(3, 0),
        "a capacity refusal must not mark the position applied"
    );
    assert_eq!(
        shared.calvin.last_applied_epoch.load(Ordering::Acquire),
        watermark_before,
        "a capacity refusal must not publish a watermark for the txn's epoch"
    );
}

/// A refused stage dispatch keeps the txn's key locks: a later txn on the
/// same key queues behind it.
#[tokio::test]
async fn stage_dispatch_refused_at_capacity_keeps_key_locks() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    let shared = Arc::clone(&scheduler.shared);
    fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))));

    assert!(
        scheduler.blocked.contains_key(&TxnId::new(4, 0)),
        "a txn on the same key must block behind the refused txn's held locks"
    );
}

/// A refused stage dispatch leaves no request-tracker entry behind.
#[tokio::test]
async fn stage_dispatch_refused_at_capacity_leaves_no_tracker_entry() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    let shared = Arc::clone(&scheduler.shared);
    fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));
    let tracked_before = shared.tracker.in_flight();

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));

    assert_eq!(
        shared.tracker.in_flight(),
        tracked_before,
        "a refused dispatch must not leave a registered tracker entry"
    );
}

/// Once a Data Plane response frees tenant capacity, the refused txn's
/// stage request reaches the Data Plane.
#[tokio::test]
async fn stage_dispatch_refused_at_capacity_is_retried_after_capacity_frees() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    let shared = Arc::clone(&scheduler.shared);
    let fillers = fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));

    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));
    let running = spawn_scheduler_loop(scheduler);
    release_filler(&shared, &mut data_side, fillers[0]);

    let arrived = await_data_plane_request(&mut data_side, |plan| {
        matches!(
            plan,
            PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic {
                epoch: 3,
                position: 0,
                ..
            })
        )
    })
    .await;
    running.stop().await;

    assert!(
        arrived,
        "the refused stage request must reach the Data Plane once capacity frees"
    );
}

#[tokio::test]
async fn in_flight_guard_skips_replayed_txn_already_in_flight() {
    let (mut scheduler, _dir) = build_test_scheduler(0);
    let txn = make_sequenced_txn(5, 0);
    let txn_id = TxnId::new(5, 0);

    // Stand in for the LIVE delivery: the txn is already in-flight (here,
    // blocked on locks — keyed by its lock_owner == apply-slot). Inserting the
    // map entry directly avoids driving the full dispatch machinery.
    scheduler.blocked.insert(
        txn_id,
        crate::control::cluster::calvin::scheduler::driver::types::BlockedTxn {
            txn: txn.clone(),
            keys: BTreeMap::new(),
            // no-determinism: test-only blocked_at timestamp for a fabricated BlockedTxn fixture.
            blocked_at: Instant::now(),
        },
    );

    let dispatched_before = scheduler.metrics.dispatch_count.load(Ordering::Relaxed);

    // Now REPLAY the same (epoch, position) through the live processing path —
    // exactly what `drain_catch_up` does for a dropped-then-recovered input that
    // overlaps an already-in-flight live one. The in-flight guard must turn it
    // into a no-op: no second dispatch, no duplicate in-flight entry.
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));

    let dispatched_after = scheduler.metrics.dispatch_count.load(Ordering::Relaxed);
    assert_eq!(
        dispatched_before, dispatched_after,
        "in-flight guard must prevent a second dispatch of an already-in-flight txn"
    );
    assert_eq!(
        scheduler.blocked.len(),
        1,
        "guard must not add a duplicate in-flight entry"
    );
    assert!(
        scheduler.pending.is_empty(),
        "guard must not have dispatched (no pending entry created)"
    );
}

#[tokio::test]
async fn release_reservation_ignores_owner_of_blocked_txn() {
    use crate::control::cluster::calvin::scheduler::lock::{LockKey, LockMode};
    use nodedb_cluster::calvin::types::ReleaseReason;

    let (mut scheduler, _dir) = build_test_scheduler(0);
    let blocker = TxnId::new(10, 0);
    let reservation_owner = TxnId::new(9, 1);
    let key = LockKey::Surrogate {
        collection: Arc::from("p"),
        surrogate: 1,
    };

    {
        let mut lm = scheduler
            .lock_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        assert_eq!(
            lm.acquire(
                blocker,
                BTreeMap::from([(key.clone(), LockMode::Exclusive)])
            )
            .outcome,
            AcquireOutcome::Ready
        );
        assert_eq!(
            lm.acquire(
                reservation_owner,
                BTreeMap::from([(key.clone(), LockMode::Exclusive)])
            )
            .outcome,
            AcquireOutcome::Blocked
        );
    }

    let mut txn = make_sequenced_txn(11, 0);
    let owner_wire = nodedb_cluster::calvin::types::TxnIdWire {
        epoch: reservation_owner.epoch,
        position: reservation_owner.position,
    };
    txn.lock_owner = Some(owner_wire);
    scheduler.blocked.insert(
        reservation_owner,
        crate::control::cluster::calvin::scheduler::driver::types::BlockedTxn {
            txn,
            keys: BTreeMap::from([(key.clone(), LockMode::Exclusive)]),
            // no-determinism: test-only timestamp on synthetic BlockedTxn fixture.
            blocked_at: Instant::now(),
        },
    );

    // Release arrives for the reservation owner while its committed txn is blocked.
    scheduler.release_reservation(owner_wire, ReleaseReason::Abort);

    // The blocked txn must keep its wait entry so releasing `blocker` promotes it.
    let promoted = {
        let mut lm = scheduler
            .lock_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        lm.release(blocker)
    };
    assert_eq!(promoted, vec![reservation_owner]);
    assert!(scheduler.blocked.contains_key(&reservation_owner));
}

#[tokio::test]
async fn release_reservation_still_releases_uncommitted_reservation() {
    use crate::control::cluster::calvin::scheduler::lock::{LockKey, LockMode};
    use nodedb_cluster::calvin::types::ReleaseReason;

    let (mut scheduler, _dir) = build_test_scheduler(0);
    let holder = TxnId::new(10, 0);
    let waiter = TxnId::new(11, 0);
    let key = LockKey::Surrogate {
        collection: Arc::from("p"),
        surrogate: 1,
    };

    {
        let mut lm = scheduler
            .lock_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        assert_eq!(
            lm.acquire_shared(holder, key.clone()).outcome,
            AcquireOutcome::Ready
        );
        assert_eq!(
            lm.acquire(waiter, BTreeMap::from([(key.clone(), LockMode::Exclusive)]))
                .outcome,
            AcquireOutcome::Blocked
        );
    }

    scheduler.release_reservation(
        nodedb_cluster::calvin::types::TxnIdWire {
            epoch: holder.epoch,
            position: holder.position,
        },
        ReleaseReason::Abort,
    );

    let lm = scheduler
        .lock_manager
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    assert!(
        lm.is_ready(waiter, &BTreeMap::from([(key, LockMode::Exclusive)])),
        "waiter must be promoted when pure reservation is released"
    );
}
