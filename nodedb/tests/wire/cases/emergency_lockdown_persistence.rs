// SPDX-License-Identifier: BUSL-1.1

//! A `PERSIST` lockdown survives a restart and a `TRANSIENT` one does not.
//! `EMERGENCY UNLOCK` clears a persisted lockdown for good.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";

/// Create the user, the collection and the second administrator.
async fn setup(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION persist_t (id INT PRIMARY KEY, n INT)",
        "INSERT INTO persist_t (id, n) VALUES (1, 10)",
        &format!("CREATE USER persist_user PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO persist_user",
        &format!("CREATE USER persist_admin PASSWORD '{PASSWORD}' ROLE superuser"),
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Start a lockdown with the two administrators it needs.
async fn lock(server: &TestServer, mode: &str) {
    let statement = format!("EMERGENCY LOCKDOWN REASON 'drill' {mode}");
    let waiting = server
        .exec(&statement)
        .await
        .expect_err("the first administrator waits for a second");
    assert!(waiting.contains("two-party"), "{waiting}");
    let (admin, handle) = server
        .connect_as("persist_admin", PASSWORD)
        .await
        .expect("connect the second administrator");
    admin
        .simple_query(&statement)
        .await
        .expect("the second administrator starts the lockdown");
    handle.abort();
}

async fn user_reads(server: &TestServer) -> Result<(), String> {
    let (user, handle) = server
        .connect_as("persist_user", PASSWORD)
        .await
        .map_err(|e| e.to_string())?;
    let result = user
        .simple_query("SELECT n FROM persist_t")
        .await
        .map(|_| ())
        .map_err(|e| match e.as_db_error() {
            Some(db) => db.message().to_string(),
            None => e.to_string(),
        });
    handle.abort();
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_persisted_lockdown_survives_a_restart_until_it_is_unlocked() {
    let server = TestServer::start().await;
    setup(&server).await;
    lock(&server, "PERSIST").await;
    let refused = user_reads(&server)
        .await
        .expect_err("locked before restart");
    assert!(refused.contains("emergency lockdown"), "{refused}");

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, dir) = TestServer::open_on_path(dir).await;
    let refused = user_reads(&server)
        .await
        .expect_err("a persisted lockdown holds after the restart");
    assert!(refused.contains("emergency lockdown"), "{refused}");

    server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect("a superuser lifts the lockdown");
    user_reads(&server)
        .await
        .expect("the user reads after the unlock");

    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    user_reads(&server)
        .await
        .expect("an unlocked node stays open after another restart");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transient_lockdown_is_gone_after_a_restart() {
    let server = TestServer::start().await;
    setup(&server).await;
    lock(&server, "TRANSIENT").await;
    let refused = user_reads(&server)
        .await
        .expect_err("locked before restart");
    assert!(refused.contains("emergency lockdown"), "{refused}");

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    user_reads(&server)
        .await
        .expect("a transient lockdown does not survive a restart");
}
