use std::time::Duration;

use nodedb_cluster::DescriptorKind;

use super::*;

/// Holds dropped without `keep` or `end`, as an early return or a
/// cancelled future drops them, end their drains in the background.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_holds_end_their_drains() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let id = DescriptorId::new(0, 7, DescriptorKind::Collection, "orders");
    super::super::drain_for_ddl_async(
        state,
        id.clone(),
        3,
        crate::control::metadata_proposer::DEFAULT_DRAIN_TIMEOUT,
        0,
    )
    .await
    .expect("an unleased descriptor drains at once");
    assert!(state.lease_drain.is_draining(&id, 3));

    let mut holds = DrainHolds::new(state);
    holds.hold(id.clone(), DrainOwner::Ddl);
    drop(holds);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while state.lease_drain.is_draining(&id, 3) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a dropped hold left its drain in force"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cluster.shutdown().await;
}

/// Kept holds leave their drains to whatever ends them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kept_holds_leave_their_drains() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let id = DescriptorId::new(0, 7, DescriptorKind::Collection, "kept");
    super::super::drain_for_ddl_async(
        state,
        id.clone(),
        3,
        crate::control::metadata_proposer::DEFAULT_DRAIN_TIMEOUT,
        0,
    )
    .await
    .expect("an unleased descriptor drains at once");

    let mut holds = DrainHolds::new(state);
    holds.hold(id.clone(), DrainOwner::Ddl);
    holds.keep();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        state.lease_drain.is_draining(&id, 3),
        "a kept hold must not end its drain"
    );
    cluster.shutdown().await;
}
