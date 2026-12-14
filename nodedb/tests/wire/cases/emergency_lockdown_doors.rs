// SPDX-License-Identifier: BUSL-1.1

//! A lockdown refuses a user on the doors other than a pgwire simple query:
//! a pgwire prepared statement and the RESP listener.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";

fn db_message(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => db.message().to_string(),
        None => e.to_string(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_statement_is_refused_during_a_lockdown() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION door_t (id INT PRIMARY KEY, n INT)",
        "INSERT INTO door_t (id, n) VALUES (1, 10)",
        &format!("CREATE USER door_user PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO door_user",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let (user, handle) = server
        .connect_as("door_user", PASSWORD)
        .await
        .expect("connect before the lockdown");
    let statement = user
        .prepare("SELECT n FROM door_t WHERE id = $1")
        .await
        .expect("prepare before the lockdown");
    user.query(&statement, &[&1_i32])
        .await
        .expect("a prepared read works before the lockdown");

    server
        .exec("EMERGENCY LOCKDOWN REASON 'doors' TRANSIENT")
        .await
        .expect("lock the node");
    let error = user
        .query(&statement, &[&1_i32])
        .await
        .expect_err("a prepared read is refused");
    assert!(
        db_message(&error).contains("emergency lockdown"),
        "{}",
        db_message(&error)
    );

    server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect("unlock the node");
    user.query(&statement, &[&1_i32])
        .await
        .expect("the prepared read works after the unlock");
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resp_command_is_refused_during_a_lockdown() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION door_kv (key STRING PRIMARY KEY, value STRING) WITH (engine='kv')")
        .await
        .expect("create the collection");
    let mut resp = server.resp_session("door_resp", "door_kv").await;
    let allowed = resp.cmd(&["SET", "k", "v"]).await;
    assert!(!allowed.is_error(), "a write works before: {allowed:?}");

    server
        .exec("EMERGENCY LOCKDOWN REASON 'doors' TRANSIENT")
        .await
        .expect("lock the node");
    let refused = resp.cmd(&["GET", "k"]).await;
    assert!(refused.is_error(), "a read is refused: {refused:?}");
    let refused = resp.cmd(&["SET", "k", "w"]).await;
    assert!(refused.is_error(), "a write is refused: {refused:?}");

    server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect("unlock the node");
    let reply = resp.cmd(&["GET", "k"]).await;
    assert!(
        !reply.is_error(),
        "a read works after the unlock: {reply:?}"
    );
}
