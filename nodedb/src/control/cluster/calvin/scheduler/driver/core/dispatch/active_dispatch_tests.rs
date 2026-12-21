use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_cluster::calvin::CalvinCompletionRegistry;
use nodedb_types::TenantId;

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    await_data_plane_request, build_test_scheduler_with_data_side, fill_tenant_inflight,
    make_local_write_txn, release_filler, spawn_scheduler_loop, test_coll_vshard,
};

/// A refused active dispatch keeps the txn in flight: its position stays
/// unapplied and its pending entry stays.
#[tokio::test]
async fn active_dispatch_refused_at_capacity_leaves_txn_unapplied() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let shared = Arc::clone(&scheduler.shared);
    fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));
    let txn_id = TxnId::new(5, 0);

    scheduler.dispatch_active_txn(make_local_write_txn(5, 0), txn_id, txn_id, BTreeMap::new());

    assert!(
        !scheduler.applied.is_applied(5, 0),
        "a refused active dispatch must not mark the position applied"
    );
    assert!(
        scheduler.pending.contains_key(&txn_id),
        "a refused active dispatch must keep the txn's pending entry"
    );
}

/// Once a Data Plane response frees tenant capacity, the refused active
/// request reaches the Data Plane.
#[tokio::test]
async fn active_dispatch_refused_at_capacity_is_retried_after_capacity_frees() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let shared = Arc::clone(&scheduler.shared);
    let fillers = fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));
    let txn_id = TxnId::new(5, 0);

    scheduler.dispatch_active_txn(make_local_write_txn(5, 0), txn_id, txn_id, BTreeMap::new());
    let running = spawn_scheduler_loop(scheduler);
    release_filler(&shared, &mut data_side, fillers[0]);

    let arrived = await_data_plane_request(&mut data_side, |plan| {
        matches!(
            plan,
            PhysicalPlan::Meta(MetaOp::CalvinExecuteActive {
                epoch: 5,
                position: 0,
                ..
            })
        )
    })
    .await;
    running.stop().await;

    assert!(
        arrived,
        "the refused active request must reach the Data Plane once capacity frees"
    );
}
