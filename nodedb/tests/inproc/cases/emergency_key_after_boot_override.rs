// SPDX-License-Identifier: BUSL-1.1

//! The recovery key clears a stored lockdown on a node a one-boot override
//! opened. The override leaves the catalog row, so the next boot locks again
//! unless the key unlock clears it.

use nodedb_test_support::pgwire_harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_key_clears_a_stored_lockdown_the_boot_override_skipped() {
    let server = TestServer::start().await;
    let rows = server
        .query_rows("EMERGENCY SET RECOVERY KEY")
        .await
        .expect("set the recovery key");
    let key = rows
        .iter()
        .find(|row| row.first().is_some_and(|item| item == "recovery_key"))
        .expect("a recovery_key row")[1]
        .clone();
    server
        .exec("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("lock");
    // The one-boot override opens the node and keeps the stored row.
    server.shared.emergency.unlock();
    let catalog = server.shared.credentials.catalog();
    assert!(catalog.load_emergency_lockdown().expect("read").is_some());

    server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect("the key unlocks a stored lockdown");
    assert!(
        catalog.load_emergency_lockdown().expect("read").is_none(),
        "the stored lockdown row is still in the catalog"
    );
}

/// A key set after the stored lockdown began is refused, even when a later
/// transient re-issue in memory makes the key look older than the lockdown.
/// The node is open after a one-boot override while the row stays, so a key
/// can be set against it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_set_after_the_stored_lockdown_is_refused_after_a_transient_reissue() {
    let server = TestServer::start().await;
    server
        .exec("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("lock");
    // The one-boot override opens the node and keeps the stored row.
    server.shared.emergency.unlock();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let rows = server
        .query_rows("EMERGENCY SET RECOVERY KEY")
        .await
        .expect("set the recovery key on the open node");
    let key = rows
        .iter()
        .find(|row| row.first().is_some_and(|item| item == "recovery_key"))
        .expect("a recovery_key row")[1]
        .clone();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    server
        .exec("EMERGENCY LOCKDOWN REASON 'again' TRANSIENT")
        .await
        .expect("re-issue");
    let refused = server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect_err("the key was set after the stored lockdown began");
    assert!(
        refused.contains("set after the lockdown began"),
        "{refused}"
    );
}

/// Break-glass clears a stored lockdown that memory no longer holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn break_glass_clears_a_stored_lockdown_the_boot_override_skipped() {
    let server = TestServer::start().await;
    server
        .exec("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("lock");
    server.shared.emergency.unlock();
    let release =
        nodedb::control::server::shared::ddl::neutral::emergency_status::release_by_break_glass(
            &server.shared,
            "test",
        )
        .await;
    assert!(release.was_locked, "a stored lockdown counts as locked");
    assert!(
        server
            .shared
            .credentials
            .catalog()
            .load_emergency_lockdown()
            .expect("read")
            .is_none(),
        "break-glass left the stored lockdown row"
    );
}
