// SPDX-License-Identifier: BUSL-1.1

//! `EMERGENCY UNLOCK WITH KEY` and the conditions around it.
//!
//! Each case boots a node with one `[emergency]` table, sets a recovery key,
//! starts a lockdown, and checks one condition at the statement that unlocks.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";
const KEYED: &str = "unlock_requires = \"superuser+recovery_key\"\ntwo_party_require_for = []\n";

fn db_message(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => db.message().to_string(),
        None => error.to_string(),
    }
}

/// Set a recovery key as the bootstrap superuser and return it.
async fn set_key(server: &TestServer) -> String {
    let rows = server
        .query_rows("EMERGENCY SET RECOVERY KEY")
        .await
        .expect("set the recovery key");
    let row = rows
        .iter()
        .find(|row| row.first().is_some_and(|item| item == "recovery_key"))
        .expect("a recovery_key row");
    row[1].clone()
}

async fn lock(server: &TestServer) {
    server
        .exec("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("lock the node");
}

async fn locked(server: &TestServer) -> bool {
    server
        .query_rows("SHOW EMERGENCY")
        .await
        .expect("show emergency")
        .iter()
        .any(|row| row.first().is_some_and(|i| i == "state") && row[1] == "locked")
}

async fn superuser(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE USER {name} PASSWORD '{PASSWORD}' ROLE superuser"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {name}: {e}"));
}

/// Run `sql` as `name` and return its refusal text.
async fn refusal_as(server: &TestServer, name: &str, sql: &str) -> String {
    let (client, handle) = server
        .connect_as(name, PASSWORD)
        .await
        .expect("connect as the superuser");
    let result = client.simple_query(sql).await;
    handle.abort();
    db_message(&result.expect_err("the statement is refused"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_unlock_is_refused_when_the_node_needs_the_key() {
    let server = TestServer::start_with_emergency(KEYED).await;
    lock(&server).await;
    let message = server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect_err("a plain unlock is refused");
    assert!(message.contains("needs the recovery key"), "{message}");
    assert!(locked(&server).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_key_needs_an_active_lockdown() {
    let server = TestServer::start_with_emergency(KEYED).await;
    let key = set_key(&server).await;
    let message = server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect_err("no lockdown is active");
    assert!(message.contains("no emergency lockdown"), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_key_needs_a_stored_key() {
    let server = TestServer::start_with_emergency(KEYED).await;
    lock(&server).await;
    let message = server
        .exec("EMERGENCY UNLOCK WITH KEY 'whatever'")
        .await
        .expect_err("no key is stored");
    assert!(message.contains("no recovery key is set"), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_right_key_unlocks_once() {
    let server = TestServer::start_with_emergency(KEYED).await;
    let key = set_key(&server).await;
    lock(&server).await;
    server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect("the key unlocks");
    assert!(!locked(&server).await);

    // The key is single use.
    lock(&server).await;
    let message = server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect_err("the key is gone");
    assert!(message.contains("no recovery key is set"), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_wrong_keys_lock_the_user_out_even_for_the_right_key() {
    let server = TestServer::start_with_emergency(KEYED).await;
    let key = set_key(&server).await;
    lock(&server).await;
    for _ in 0..5 {
        let message = server
            .exec("EMERGENCY UNLOCK WITH KEY 'wrong'")
            .await
            .expect_err("a wrong key is refused");
        assert!(message.contains("recovery key refused"), "{message}");
    }
    let message = server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect_err("the user is locked out");
    assert!(
        message.contains("too many wrong recovery keys"),
        "{message}"
    );
    assert!(locked(&server).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_young_lockdown_waits_for_the_minimum_age() {
    let body = format!("{KEYED}recovery_min_lock_secs = 3600\n");
    let server = TestServer::start_with_emergency(&body).await;
    let key = set_key(&server).await;
    lock(&server).await;
    let message = server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect_err("the lockdown is too young");
    assert!(message.contains("more seconds"), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_outside_the_list_cannot_use_the_key() {
    let outside = format!("{KEYED}recovery_allow_from = [\"10.99.0.0/16\"]\n");
    let server = TestServer::start_with_emergency(&outside).await;
    let key = set_key(&server).await;
    lock(&server).await;
    let message = server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect_err("the source is not listed");
    assert!(
        message.contains("not allowed from this source"),
        "{message}"
    );
    assert!(locked(&server).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listed_source_can_use_the_key() {
    let inside = format!("{KEYED}recovery_allow_from = [\"127.0.0.1/32\", \"::1/128\"]\n");
    let server = TestServer::start_with_emergency(&inside).await;
    let key = set_key(&server).await;
    lock(&server).await;
    server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect("a listed source unlocks");
    assert!(!locked(&server).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_superuser_who_locked_cannot_use_the_key() {
    let body = format!("{KEYED}recovery_distinct_actor = true\n");
    let server = TestServer::start_with_emergency(&body).await;
    superuser(&server, "rk_a").await;
    superuser(&server, "rk_b").await;
    let key = set_key(&server).await;
    let (a, handle) = server
        .connect_as("rk_a", PASSWORD)
        .await
        .expect("connect rk_a");
    a.simple_query("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("rk_a locks the node");
    handle.abort();

    let message = refusal_as(
        &server,
        "rk_a",
        &format!("EMERGENCY UNLOCK WITH KEY '{key}'"),
    )
    .await;
    assert!(message.contains("another superuser"), "{message}");

    let (b, handle) = server
        .connect_as("rk_b", PASSWORD)
        .await
        .expect("connect rk_b");
    b.simple_query(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect("another superuser unlocks");
    handle.abort();
    assert!(!locked(&server).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_superuser_repeats_the_statement_to_approve() {
    let body = format!("{KEYED}recovery_require_second_approver = true\n");
    let server = TestServer::start_with_emergency(&body).await;
    superuser(&server, "ap_a").await;
    superuser(&server, "ap_b").await;
    let key = set_key(&server).await;
    lock(&server).await;
    let statement = format!("EMERGENCY UNLOCK WITH KEY '{key}'");

    let message = refusal_as(&server, "ap_a", &statement).await;
    assert!(message.contains("two-party authorization"), "{message}");
    assert!(locked(&server).await);

    let (b, handle) = server
        .connect_as("ap_b", PASSWORD)
        .await
        .expect("connect ap_b");
    b.simple_query(&statement)
        .await
        .expect("the second superuser approves");
    handle.abort();
    assert!(!locked(&server).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_superuser_who_set_a_transient_lockdown_cannot_use_the_key() {
    let body = format!("{KEYED}recovery_distinct_actor = true\n");
    let server = TestServer::start_with_emergency(&body).await;
    superuser(&server, "rk_a").await;
    superuser(&server, "rk_b").await;
    let key = set_key(&server).await;
    let (a, handle) = server
        .connect_as("rk_a", PASSWORD)
        .await
        .expect("connect rk_a");
    a.simple_query("EMERGENCY LOCKDOWN REASON 'drill' TRANSIENT")
        .await
        .expect("rk_a locks the node");
    handle.abort();

    let message = refusal_as(
        &server,
        "rk_a",
        &format!("EMERGENCY UNLOCK WITH KEY '{key}'"),
    )
    .await;
    assert!(message.contains("another superuser"), "{message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_cannot_be_set_during_a_lockdown() {
    let server = TestServer::start_with_emergency(KEYED).await;
    set_key(&server).await;
    lock(&server).await;
    let message = server
        .exec("EMERGENCY SET RECOVERY KEY")
        .await
        .expect_err("a lockdown refuses a new key");
    assert!(
        message.contains("refused while a lockdown is active"),
        "{message}"
    );
    assert!(locked(&server).await);
}

/// Two eligible superusers set a lockdown together. Both are setters, so the
/// distinct-actor rule must not bar both of them from the key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lockdown_set_by_both_superusers_can_still_be_lifted_with_the_key() {
    let body = "unlock_requires = \"superuser+recovery_key\"\n\
                recovery_distinct_actor = true\n\
                two_party_require_for = [\"EMERGENCY LOCKDOWN\"]\n";
    let server = TestServer::start_with_emergency(body).await;
    superuser(&server, "rk_a").await;
    let key = set_key(&server).await;

    let first = server
        .exec("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect_err("the first approval waits for a second superuser");
    assert!(
        first.contains("two-party authorization required"),
        "{first}"
    );
    let (a, handle) = server
        .connect_as("rk_a", PASSWORD)
        .await
        .expect("connect rk_a");
    a.simple_query("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("the second superuser completes the lockdown");
    handle.abort();
    assert!(locked(&server).await);

    let (a, handle) = server
        .connect_as("rk_a", PASSWORD)
        .await
        .expect("connect rk_a");
    a.simple_query(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect("a setter lifts it when no other superuser is eligible");
    handle.abort();
    assert!(!locked(&server).await);
}

/// A transient re-issue over a stored lockdown leaves the row in place. The
/// key unlock must clear that row, or the node boots locked again with the key
/// already spent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_key_unlock_clears_a_stored_row_after_a_transient_reissue() {
    let server = TestServer::start_with_emergency(KEYED).await;
    let key = set_key(&server).await;
    lock(&server).await;
    server
        .exec("EMERGENCY LOCKDOWN REASON 'again' TRANSIENT")
        .await
        .expect("a transient lockdown replaces the persisted one in memory");
    server
        .exec(&format!("EMERGENCY UNLOCK WITH KEY '{key}'"))
        .await
        .expect("the key unlocks");
    assert!(!locked(&server).await);

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path_with_emergency(dir, KEYED).await;
    assert!(
        !locked(&server).await,
        "the stored lockdown row came back after a restart"
    );
}
