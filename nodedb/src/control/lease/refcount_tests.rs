use std::sync::Arc;
use std::time::Duration;

use super::*;
use nodedb_cluster::DescriptorKind;

use crate::bridge::dispatch::Dispatcher;
use crate::control::lease::DEFAULT_LEASE_DURATION;
use crate::wal::WalManager;

fn id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

#[test]
fn first_increment_returns_one() {
    let rc = LeaseRefCount::new();
    let a = id("a");
    assert_eq!(rc.increment(&a, 1), 1);
}

#[test]
fn second_increment_returns_two() {
    let rc = LeaseRefCount::new();
    let a = id("a");
    rc.increment(&a, 1);
    assert_eq!(rc.increment(&a, 1), 2);
}

#[test]
fn decrement_to_zero_removes_entry() {
    let rc = LeaseRefCount::new();
    let a = id("a");
    rc.increment(&a, 1);
    assert_eq!(rc.decrement(&a, 1), 0);
    assert_eq!(rc.current(&a), 0);
    assert_eq!(rc.distinct_count(), 0);
}

#[test]
fn decrement_preserves_shared_lease() {
    let rc = LeaseRefCount::new();
    let a = id("a");
    rc.increment(&a, 1);
    rc.increment(&a, 1);
    assert_eq!(rc.decrement(&a, 1), 1);
    assert_eq!(rc.current(&a), 1);
    assert_eq!(rc.distinct_count(), 1);
}

#[test]
fn distinct_descriptors_track_independently() {
    let rc = LeaseRefCount::new();
    let a = id("a");
    let b = id("b");
    rc.increment(&a, 1);
    rc.increment(&b, 1);
    assert_eq!(rc.distinct_count(), 2);
    rc.decrement(&a, 1);
    assert_eq!(rc.distinct_count(), 1);
    assert_eq!(rc.current(&a), 0);
    assert_eq!(rc.current(&b), 1);
}

#[test]
fn decrement_on_unknown_id_is_safe() {
    let rc = LeaseRefCount::new();
    assert_eq!(rc.decrement(&id("nothing"), 1), 0);
}

#[test]
fn exact_version_decrement_preserves_other_version() {
    let rc = LeaseRefCount::new();
    let a = id("a");
    rc.increment(&a, 1);
    rc.increment(&a, 2);

    assert_eq!(rc.decrement(&a, 2), 0);
    assert_eq!(rc.current(&a), 1);
    assert_eq!(rc.current_at_or_below(&a, 1), 1);
    assert_eq!(rc.current_at_or_below(&a, 2), 1);
}

#[test]
fn empty_scope_drops_cleanly() {
    let scope = QueryLeaseScope::empty();
    drop(scope); // does not panic even without a runtime
}

#[test]
fn dropping_the_last_holder_keeps_the_lease_granted() {
    let (state, descriptor, scope, _directory) = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build temporary runtime");
        let values = runtime.block_on(async {
            let directory = tempfile::tempdir().expect("create lease release test directory");
            let wal = Arc::new(
                WalManager::open_for_testing(&directory.path().join("lease-release.wal"))
                    .expect("open lease release test WAL"),
            );
            let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
            let state = crate::control::state::SharedState::new(dispatcher, wal)
                .expect("construct lease release state");
            let descriptor = id("no-runtime-drop");
            state.lease_refcount.increment(&descriptor, 1);
            // The grant as the metadata applier installs it. This test
            // covers the holder count, not the proposal.
            let expires_at = nodedb_types::Hlc::new(
                state.hlc_clock.peek().wall_ns + DEFAULT_LEASE_DURATION.as_nanos() as u64,
                0,
            );
            state
                .metadata_cache
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .leases
                .insert(
                    (descriptor.clone(), state.node_id),
                    nodedb_cluster::DescriptorLease {
                        descriptor_id: descriptor.clone(),
                        version: 1,
                        node_id: state.node_id,
                        expires_at,
                    },
                );
            let scope = QueryLeaseScope::new(vec![(descriptor.clone(), 1)], &state)
                .expect("register the scope's holder");

            (state, descriptor, scope, directory)
        });
        drop(runtime);
        values
    };
    assert!(tokio::runtime::Handle::try_current().is_err());

    drop(scope);

    assert_eq!(state.lease_refcount.current(&descriptor), 0);
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        state.lookup_lease_for_self(&descriptor).is_some(),
        "an idle lease stays granted until a drain or its expiry"
    );
}
