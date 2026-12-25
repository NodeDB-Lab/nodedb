// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for:
//! - `#688`: concurrent `CREATE COLLECTION` inside a transaction must fail at
//!   `COMMIT` with SQLSTATE `42P07` instead of overwriting the other session's
//!   collection and breaking restart (and `IF NOT EXISTS` must be a no-op).
//! - `#680`: a `CREATE CHANGE STREAM` buffered inside a transaction must be
//!   visible to `SHOW CHANGE STREAMS` and `CREATE CONSUMER GROUP` in the same
//!   transaction before `COMMIT`.

use crate::harness::TestServer;

const PASSWORD: &str = "ddl-race-Pw-1!";

async fn second_admin_session(
    server: &TestServer,
    user: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .expect("CREATE USER");
    server
        .exec(&format!("GRANT ROLE tenant_admin TO {user}"))
        .await
        .expect("GRANT ROLE tenant_admin");
    server
        .connect_as(user, PASSWORD)
        .await
        .expect("connect second session")
}

async fn exec_client(client: &tokio_postgres::Client, sql: &str) {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

async fn query_rows_client(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|msg| match msg {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or_default().to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// `#688`: Session A begins a transaction and runs `CREATE COLLECTION t1` with
/// schema 1. Session B creates `t1` with schema 2 and inserts a row. Session A's
/// `COMMIT` must fail with SQLSTATE `42P07`, Session B's row must stay readable,
/// and the server must restart cleanly on the same data directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_create_collection_in_txn_fails_with_42p07_and_survives_restart() {
    let server = TestServer::start().await;
    let (session_b, _task_b) = second_admin_session(&server, "race_admin_a").await;

    server.exec("BEGIN").await.expect("BEGIN");
    server
        .exec(
            "CREATE COLLECTION t1 (id UUID PRIMARY KEY, body TEXT, code TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("Session A CREATE COLLECTION");

    exec_client(
        &session_b,
        "CREATE COLLECTION t1 (id UUID PRIMARY KEY, code TEXT, n INT) \
         WITH (engine='document_strict')",
    )
    .await;
    exec_client(
        &session_b,
        "INSERT INTO t1 (id, code, n) \
         VALUES ('00000000-0000-0000-0000-000000000001', 'x', 1)",
    )
    .await;
    let before = query_rows_client(&session_b, "SELECT code, n FROM t1").await;
    assert_eq!(before, vec![vec!["x".to_string(), "1".to_string()]]);

    let commit_err = server
        .exec("COMMIT")
        .await
        .expect_err("Session A COMMIT must fail when Session B already created t1");
    assert!(
        commit_err.contains("already exists"),
        "expected already exists error, got: {commit_err}"
    );

    let after = query_rows_client(&session_b, "SELECT code, n FROM t1").await;
    assert_eq!(after, vec![vec!["x".to_string(), "1".to_string()]]);

    drop(session_b);
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let after_restart = server
        .query_rows("SELECT code, n FROM t1")
        .await
        .expect("Session B row must remain readable after restart");
    assert_eq!(after_restart, vec![vec!["x".to_string(), "1".to_string()]]);
}

/// `#688` sibling: `CREATE COLLECTION IF NOT EXISTS` inside a transaction must
/// absorb a concurrent create before `COMMIT` without overwriting its schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_create_collection_if_not_exists_in_txn_does_not_overwrite() {
    let server = TestServer::start().await;
    let (session_b, _task_b) = second_admin_session(&server, "race_admin_b").await;

    server.exec("BEGIN").await.expect("BEGIN");
    server
        .exec(
            "CREATE COLLECTION IF NOT EXISTS t_ine (id TEXT PRIMARY KEY, body TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("Session A CREATE COLLECTION IF NOT EXISTS");

    exec_client(
        &session_b,
        "CREATE COLLECTION t_ine (id TEXT PRIMARY KEY, code TEXT, n INT) \
         WITH (engine='document_strict')",
    )
    .await;
    exec_client(
        &session_b,
        "INSERT INTO t_ine (id, code, n) VALUES ('k1', 'ok', 42)",
    )
    .await;

    server
        .exec("COMMIT")
        .await
        .expect("IF NOT EXISTS COMMIT must succeed as a no-op");

    let rows = server
        .query_rows("SELECT id, code, n FROM t_ine")
        .await
        .expect("Session B schema and row must survive IF NOT EXISTS COMMIT");
    assert_eq!(
        rows,
        vec![vec!["k1".to_string(), "ok".to_string(), "42".to_string()]]
    );
}

/// `#680`: a change stream created inside a transaction must be visible to both
/// `SHOW CHANGE STREAMS` and `CREATE CONSUMER GROUP` in that same transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_stream_created_in_txn_is_visible_to_consumer_group_and_show() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION cs_vis_coll (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("CREATE COLLECTION");

    server.exec("BEGIN").await.expect("BEGIN");
    server
        .exec("CREATE CHANGE STREAM cs_vis_stream ON cs_vis_coll")
        .await
        .expect("CREATE CHANGE STREAM");

    let in_txn_streams = server
        .query_rows("SHOW CHANGE STREAMS")
        .await
        .expect("SHOW CHANGE STREAMS inside transaction");
    assert!(
        in_txn_streams
            .iter()
            .any(|r| r.first().map(String::as_str) == Some("cs_vis_stream")),
        "in-txn SHOW CHANGE STREAMS must list cs_vis_stream, got: {in_txn_streams:?}"
    );

    server
        .exec("CREATE CONSUMER GROUP cs_vis_group ON cs_vis_stream")
        .await
        .expect("CREATE CONSUMER GROUP must see the change stream created earlier in the txn");

    server.exec("COMMIT").await.expect("COMMIT");

    let committed_streams = server
        .query_rows("SHOW CHANGE STREAMS")
        .await
        .expect("SHOW CHANGE STREAMS after commit");
    assert!(
        committed_streams
            .iter()
            .any(|r| r.first().map(String::as_str) == Some("cs_vis_stream")),
        "committed SHOW CHANGE STREAMS must list cs_vis_stream, got: {committed_streams:?}"
    );
}
