// SPDX-License-Identifier: BUSL-1.1

//! Two-person mode, the cooling period and the last-two protection.
//!
//! Two-person mode turns on at boot when `require_two_superusers` is set and
//! two eligible superusers exist. A superuser made while it is on stays
//! pending for `superuser_cooling_hours` and does not count as eligible.

use crate::harness::{TestDataDir, TestServer};

const PASSWORD: &str = "Pw0rd-Pw0rd-1";
const TICKED: &str = "require_two_superusers = true\nsuperuser_cooling_hours = 24\n";

async fn item(server: &TestServer, name: &str) -> String {
    server
        .query_rows("SHOW EMERGENCY")
        .await
        .expect("show emergency")
        .into_iter()
        .find(|row| row.first().is_some_and(|i| i == name))
        .map(|row| row[1].clone())
        .unwrap_or_else(|| panic!("SHOW EMERGENCY has no {name} row"))
}

async fn superuser(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE USER {name} PASSWORD '{PASSWORD}' ROLE superuser"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {name}: {e}"));
}

/// Restart the node on the same data with the same `[emergency]` table. The
/// first call passes `None` and takes the directory from the server. The
/// caller keeps the returned directory alive and passes it to the next call.
async fn restart(
    server: TestServer,
    dir: Option<TestDataDir>,
    body: &str,
) -> (TestServer, TestDataDir) {
    let (server, dir) = match dir {
        Some(dir) => (server, dir),
        None => server.take_dir(),
    };
    server.graceful_shutdown().await;
    TestServer::open_on_path_with_emergency(dir, body).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_superuser_keeps_the_mode_off_and_can_lock_alone() {
    let server = TestServer::start_with_emergency(TICKED).await;
    assert_eq!(item(&server, "two_person_mode").await, "off");
    server
        .exec("EMERGENCY LOCKDOWN REASON 'alone' TRANSIENT")
        .await
        .expect("a lone superuser locks the node");
    server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect("and unlocks it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_eligible_superusers_turn_the_mode_on_at_boot() {
    let server = TestServer::start_with_emergency(TICKED).await;
    superuser(&server, "tp_b").await;
    assert_eq!(
        item(&server, "two_person_mode").await,
        "off",
        "the mode turns on at boot, not at the first extra superuser"
    );
    let (server, _dir) = restart(server, None, TICKED).await;
    assert_eq!(item(&server, "two_person_mode").await, "on");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_superuser_is_pending_and_the_last_two_stay() {
    let server = TestServer::start_with_emergency(TICKED).await;
    superuser(&server, "tp_b").await;
    let (server, _dir) = restart(server, None, TICKED).await;
    assert_eq!(item(&server, "two_person_mode").await, "on");

    // The cooling period counts from the second the superuser is made.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    superuser(&server, "tp_c").await;
    let eligible = item(&server, "eligible_superusers").await;
    assert!(eligible.starts_with("2 "), "{eligible}");
    assert!(!eligible.contains("tp_c"), "{eligible}");

    // A pending superuser cannot start a two-party lockdown.
    let (c, handle) = server
        .connect_as("tp_c", PASSWORD)
        .await
        .expect("connect tp_c");
    let error = c
        .simple_query("EMERGENCY LOCKDOWN REASON 'pending' TRANSIENT")
        .await
        .expect_err("a pending superuser is refused");
    let message = error
        .as_db_error()
        .map_or_else(|| error.to_string(), |db| db.message().to_string());
    assert!(message.contains("still pending"), "{message}");
    handle.abort();

    // Removing an eligible superuser would leave one: refused.
    let message = server
        .exec("DROP USER tp_b")
        .await
        .expect_err("the last two eligible superusers stay");
    assert!(
        message.contains("two-person mode needs two eligible superusers"),
        "{message}"
    );
    let message = server
        .exec("REVOKE ROLE superuser FROM tp_b")
        .await
        .expect_err("a demotion is refused too");
    assert!(
        message.contains("two-person mode needs two eligible superusers"),
        "{message}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_removing_the_tick_and_restarting_turns_the_mode_off() {
    let server = TestServer::start_with_emergency(TICKED).await;
    superuser(&server, "tp_b").await;
    let (server, dir) = restart(server, None, TICKED).await;
    assert_eq!(item(&server, "two_person_mode").await, "on");

    // The mode stays on while the tick stays.
    let (server, dir) = restart(server, Some(dir), TICKED).await;
    assert_eq!(item(&server, "two_person_mode").await, "on");

    let (server, _dir) = restart(server, Some(dir), "require_two_superusers = false\n").await;
    assert_eq!(item(&server, "two_person_mode").await, "off");
}
