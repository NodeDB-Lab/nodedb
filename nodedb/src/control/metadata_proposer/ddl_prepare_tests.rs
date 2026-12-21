use std::sync::Arc;

use super::*;

fn owner(shared: &SharedState) -> Option<u64> {
    let current = *shared
        .metadata_ddl
        .owner
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    current.map(|owner| owner.token)
}

/// A preparation lease dropped unreleased, as a cancelled DDL drops it,
/// is released by the background releaser without blocking the drop.
#[tokio::test]
async fn a_dropped_preparation_lease_is_released_in_the_background() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let token = {
        let handle = state.metadata_raft_handle().expect("metadata raft handle");
        let lease = acquire_ddl_prepare_lease_async(&state, handle.as_ref())
            .await
            .expect("take the preparation lease");
        assert_eq!(owner(&state), Some(lease.token()));
        lease.token()
    };
    assert_eq!(
        owner(&state),
        Some(token),
        "the drop itself proposes nothing"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while owner(&state).is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the background releaser did not release the dropped lease"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(state);
    cluster.shutdown().await;
}

/// An acquire cancelled at any point, before or after its propose
/// applied, leaves the lease free well before the leader's reclaim
/// window: the next acquire gets it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_acquire_never_strands_the_lease() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let handle = state.metadata_raft_handle().expect("metadata raft handle");
    for cancel_after_us in [0u64, 100, 500, 1_000, 2_000, 5_000, 10_000] {
        let cancelled = tokio::time::timeout(
            Duration::from_micros(cancel_after_us),
            acquire_ddl_prepare_lease_async(&state, handle.as_ref()),
        )
        .await;
        match cancelled {
            Ok(lease) => lease.expect("acquire").release().await,
            Err(_elapsed) => {}
        }
        let lease = tokio::time::timeout(
            Duration::from_secs(5),
            acquire_ddl_prepare_lease_async(&state, handle.as_ref()),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "an acquire cancelled after {cancel_after_us}us left the lease held; the \
                 next acquire waited for the reclaim"
            )
        })
        .expect("acquire after a cancelled acquire");
        lease.release().await;
    }
    drop(state);
    cluster.shutdown().await;
}
