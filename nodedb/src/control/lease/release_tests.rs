use std::sync::Arc;

use nodedb_cluster::{DescriptorId, DescriptorKind};

use super::*;
use crate::control::cluster::test_one_node;
use crate::control::lease::{DEFAULT_LEASE_DURATION, acquire_lease_after_admission};

fn id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_scope_release_removes_unheld_lease() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let descriptor = id("last-scope");
    state.lease_refcount.increment(&descriptor, 1);
    acquire_lease_after_admission(state, descriptor.clone(), 1, DEFAULT_LEASE_DURATION)
        .await
        .expect("grant the lease through the metadata group");

    assert_eq!(state.lease_refcount.decrement(&descriptor, 1), 0);
    LeaseReleaseHandle::from_shared(state)
        .expect("release handle")
        .release_if_unheld(vec![descriptor.clone()])
        .await
        .expect("release last scope lease");

    assert!(state.lookup_lease_for_self(&descriptor).is_none());
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readmission_before_release_gate_check_preserves_lease() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let descriptor = id("readmitted");
    state
        .acquire_descriptor_lease(descriptor.clone(), 1, DEFAULT_LEASE_DURATION)
        .await
        .expect("grant the lease through the metadata group");

    let gate = state.lease_grant_gate.lock().await;
    let release_state = Arc::clone(state);
    let release_descriptor = descriptor.clone();
    let release = tokio::spawn(async move {
        LeaseReleaseHandle::from_shared(&release_state)?
            .release_if_unheld(vec![release_descriptor])
            .await
    });

    // The release cannot inspect refcounts until the held grant gate is
    // dropped; this reservation is therefore visible to its gate check.
    state.lease_refcount.increment(&descriptor, 1);
    drop(gate);
    release
        .await
        .expect("release task panicked")
        .expect("conditional release failed");

    assert!(state.lookup_lease_for_self(&descriptor).is_some());
    state.lease_refcount.decrement(&descriptor, 1);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn release_first_requires_later_admission_to_regrant() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let descriptor = id("regrant");
    state
        .acquire_descriptor_lease(descriptor.clone(), 1, DEFAULT_LEASE_DURATION)
        .await
        .expect("grant the lease through the metadata group");
    LeaseReleaseHandle::from_shared(state)
        .expect("release handle")
        .release_if_unheld(vec![descriptor.clone()])
        .await
        .expect("release unheld lease");
    assert!(state.lookup_lease_for_self(&descriptor).is_none());

    // This mirrors an admission that follows release: it reserves before
    // the grant path, which cache-rechecks under the same gate and grants.
    state.lease_refcount.increment(&descriptor, 1);
    acquire_lease_after_admission(state, descriptor.clone(), 1, DEFAULT_LEASE_DURATION)
        .await
        .expect("regrant after release");

    assert!(state.lookup_lease_for_self(&descriptor).is_some());
    state.lease_refcount.decrement(&descriptor, 1);
    cluster.shutdown().await;
}
