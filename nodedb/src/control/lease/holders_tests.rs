use std::time::Duration;

use nodedb_cluster::DescriptorKind;

use super::*;

fn id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

#[test]
fn revoke_reaches_only_holders_of_that_descriptor() {
    let holders = LeaseHolders::new();
    let orders = holders
        .register(&[(id("orders"), 1)], None)
        .expect("register");
    let users = holders
        .register(&[(id("users"), 1)], None)
        .expect("register");

    assert_eq!(holders.revoke(&[id("orders")]), 1);
    assert!(matches!(
        orders.revocation().revoked_error(),
        Some(Error::RetryableSchemaChanged { .. })
    ));
    assert!(users.revocation().revoked_error().is_none());
}

#[test]
fn deregistered_holds_are_not_revoked() {
    let holders = LeaseHolders::new();
    let ticket = holders
        .register(&[(id("orders"), 1), (id("users"), 1)], None)
        .expect("register");
    assert_eq!(holders.tracked(), 2);
    holders.deregister(&ticket);
    assert_eq!(holders.tracked(), 0);
    assert_eq!(holders.revoke_all(), 0);
}

/// Only a hold its owner keeps at a drained version blocks that owner,
/// and a deregistered hold blocks nothing.
#[test]
fn owner_blocks_drain_only_for_its_own_drained_holds() {
    use nodedb_cluster::DrainOwner;

    let holders = LeaseHolders::new();
    let drains = super::super::DescriptorDrainTracker::new();
    let mine = holders
        .register(&[(id("orders"), 1)], Some(7))
        .expect("register");
    let _other = holders
        .register(&[(id("users"), 1)], Some(8))
        .expect("register");
    assert!(!holders.owner_blocks_drain(7, &drains), "no drain yet");

    drains.install_start(id("orders"), DrainOwner::Ddl, 1, nodedb_types::Hlc::ZERO, 1);
    assert!(holders.owner_blocks_drain(7, &drains));
    assert!(
        !holders.owner_blocks_drain(8, &drains),
        "8 holds users only"
    );
    assert!(!holders.owner_blocks_drain(9, &drains), "9 holds nothing");

    holders.deregister(&mine);
    assert!(!holders.owner_blocks_drain(7, &drains));
}

/// A hold at a version past the drain's range does not block its owner.
#[test]
fn a_newer_hold_does_not_block_an_older_drain() {
    use nodedb_cluster::DrainOwner;

    let holders = LeaseHolders::new();
    let drains = super::super::DescriptorDrainTracker::new();
    let _ticket = holders
        .register(&[(id("orders"), 2)], Some(7))
        .expect("register");
    drains.install_start(id("orders"), DrainOwner::Ddl, 1, nodedb_types::Hlc::ZERO, 1);
    assert!(!holders.owner_blocks_drain(7, &drains));
}

#[test]
fn registration_is_bounded() {
    let holders = LeaseHolders::new();
    let many: Vec<(DescriptorId, u64)> = (0..MAX_TRACKED_LEASE_HOLDS)
        .map(|i| (id(&format!("c{i}")), 1))
        .collect();
    let _full = holders.register(&many, None).expect("fill to the cap");
    assert!(matches!(
        holders.register(&[(id("one_more"), 1)], None),
        Err(Error::RetryableSchemaChanged { .. })
    ));
}

#[tokio::test]
async fn revoked_future_resolves_on_revoke() {
    let holders = Arc::new(LeaseHolders::new());
    let ticket = holders
        .register(&[(id("orders"), 1)], None)
        .expect("register");
    let revocation = Arc::clone(ticket.revocation());
    let waiter = tokio::spawn(async move { revocation.revoked().await });
    tokio::task::yield_now().await;
    holders.revoke(&[id("orders")]);
    let error = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("revocation observed promptly")
        .expect("waiter did not panic");
    assert!(matches!(error, Error::RetryableSchemaChanged { .. }));
}

/// A long-running statement under a lease is cancelled with a retryable
/// error once a release of that lease for this node applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_running_query_is_cancelled_when_its_lease_is_released() {
    use crate::control::planner::descriptor_set::DescriptorVersionSet;

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let descriptor = id("orders");
    let mut versions = DescriptorVersionSet::new();
    versions.record(
        descriptor.clone(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    );
    let scope = state
        .acquire_plan_lease_scope(&versions)
        .await
        .expect("admit the statement");
    assert_eq!(state.lease_runtime.holders.tracked(), 1);

    let running = tokio::spawn(async move {
        scope
            .guard(tokio::time::sleep(Duration::from_secs(600)))
            .await
    });
    tokio::task::yield_now().await;

    revoke_on_release(&state, state.node_id + 1, std::slice::from_ref(&descriptor));
    assert!(
        !running.is_finished(),
        "another node's release must not cancel"
    );

    revoke_on_release(&state, state.node_id, std::slice::from_ref(&descriptor));
    let outcome = tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("the statement ends promptly")
        .expect("the statement task did not panic");
    assert!(matches!(outcome, Err(Error::RetryableSchemaChanged { .. })));
    assert_eq!(
        state.lease_runtime.holders.tracked(),
        0,
        "the scope deregistered on drop"
    );
    drop(state);
    cluster.shutdown().await;
}

/// Lost metadata-leader contact revokes every running statement; contact
/// within the window revokes none.
#[tokio::test]
async fn lost_leader_contact_revokes_running_statements() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    let directory = tempfile::tempdir().expect("create holder test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("fence.wal"))
            .expect("open holder test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct holder test state");
    let in_contact = Arc::new(AtomicBool::new(true));
    let probe = Arc::clone(&in_contact);
    let contact: Arc<dyn Fn(Duration) -> bool + Send + Sync> =
        Arc::new(move |_window| probe.load(Ordering::SeqCst));
    if state.lease_runtime.metadata_contact.set(contact).is_err() {
        panic!("metadata contact fn already set in a fresh test state");
    }
    let ticket = state
        .lease_runtime
        .holders
        .register(&[(id("orders"), 1)], None)
        .expect("register");

    revoke_if_fenced(&state);
    assert!(ticket.revocation().revoked_error().is_none());

    in_contact.store(false, Ordering::SeqCst);
    revoke_if_fenced(&state);
    assert!(ticket.revocation().revoked_error().is_some());
    state.lease_runtime.holders.deregister(&ticket);
}

/// A statement boundary after revocation fails, and a guard refuses even
/// work that is already complete: nothing runs on a revoked scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoked_scope_fails_boundary_checks_and_guards() {
    use crate::control::planner::descriptor_set::DescriptorVersionSet;

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let descriptor = id("orders");
    let mut versions = DescriptorVersionSet::new();
    versions.record(
        descriptor.clone(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    );
    let scope = state
        .acquire_plan_lease_scope(&versions)
        .await
        .expect("admit the statement");
    assert!(scope.check_not_revoked().is_ok());
    assert!(matches!(scope.guard(async { 7 }).await, Ok(7)));

    revoke_on_release(&state, state.node_id, std::slice::from_ref(&descriptor));
    assert!(matches!(
        scope.check_not_revoked(),
        Err(Error::RetryableSchemaChanged { .. })
    ));
    assert!(matches!(
        scope.guard(async { 7 }).await,
        Err(Error::RetryableSchemaChanged { .. })
    ));
    drop(scope);
    drop(state);
    cluster.shutdown().await;
}
