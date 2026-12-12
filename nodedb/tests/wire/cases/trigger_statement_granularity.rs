// SPDX-License-Identifier: BUSL-1.1

//! A `FOR EACH STATEMENT` trigger runs once per statement. The row path of a
//! write fires only `FOR EACH ROW` triggers, so a statement trigger does not
//! also run once per row.

use std::time::Duration;

use crate::harness::TestServer;

const STRICT: &str = "(id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `orders` and a one-row `counter`. Each statement trigger adds 1 to the
/// counter, so the counter reads the number of times the trigger body ran.
async fn setup(server: &TestServer, trigger_ddl: &str) {
    exec(server, &format!("CREATE COLLECTION orders {STRICT}")).await;
    exec(server, &format!("CREATE COLLECTION counter {STRICT}")).await;
    exec(server, "INSERT INTO counter (id, v) VALUES ('c', 0)").await;
    exec(server, trigger_ddl).await;
}

async fn counter(server: &TestServer) -> String {
    let rows = server
        .query_rows("SELECT v FROM counter WHERE id = 'c'")
        .await
        .unwrap_or_else(|e| panic!("read counter: {e}"));
    rows[0][0].clone()
}

async fn ids(server: &TestServer, collection: &str) -> Vec<String> {
    server
        .query_text(&format!("SELECT id FROM {collection} ORDER BY id"))
        .await
        .unwrap_or_else(|e| panic!("read {collection}: {e}"))
}

/// Wait until `collection` holds `id`, guaranteeing earlier Event Plane
/// events on the same partition have finished.
async fn wait_for(server: &TestServer, collection: &str, id: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !ids(server, collection).await.iter().any(|row| row == id) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{collection} never received {id}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

const BUMP: &str = "BEGIN UPDATE counter SET v = v + 1 WHERE id = 'c'; END";

/// One INSERT of three rows runs a SYNC AFTER INSERT statement trigger once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_insert_statement_trigger_runs_once_per_statement() {
    let server = TestServer::start().await;
    setup(
        &server,
        &format!("CREATE SYNC TRIGGER t AFTER INSERT ON orders FOR EACH STATEMENT {BUMP}"),
    )
    .await;
    exec(
        &server,
        "INSERT INTO orders (id, v) VALUES ('a', 1), ('b', 2), ('c', 3)",
    )
    .await;
    assert_eq!(counter(&server).await, "1");
}

/// One UPDATE of two rows runs a SYNC AFTER UPDATE statement trigger once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_update_statement_trigger_runs_once_per_statement() {
    let server = TestServer::start().await;
    setup(
        &server,
        &format!("CREATE SYNC TRIGGER t AFTER UPDATE ON orders FOR EACH STATEMENT {BUMP}"),
    )
    .await;
    exec(
        &server,
        "INSERT INTO orders (id, v) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    exec(&server, "UPDATE orders SET v = v + 1").await;
    assert_eq!(counter(&server).await, "1");
}

/// One DELETE of two rows runs a SYNC AFTER DELETE statement trigger once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_delete_statement_trigger_runs_once_per_statement() {
    let server = TestServer::start().await;
    setup(
        &server,
        &format!("CREATE SYNC TRIGGER t AFTER DELETE ON orders FOR EACH STATEMENT {BUMP}"),
    )
    .await;
    exec(
        &server,
        "INSERT INTO orders (id, v) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    exec(&server, "DELETE FROM orders WHERE v > 0").await;
    assert_eq!(counter(&server).await, "1");
}

/// BEFORE and INSTEAD OF fire per row only. A statement-level one is refused at
/// creation, so no trigger is stored that never runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_and_instead_of_statement_triggers_are_refused() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION orders {STRICT}")).await;
    for timing in ["BEFORE", "INSTEAD OF"] {
        server
            .expect_error(
                &format!("CREATE TRIGGER t {timing} INSERT ON orders FOR EACH STATEMENT {BUMP}"),
                "FOR EACH STATEMENT is not supported",
            )
            .await;
        server
            .expect_error(
                &format!("CREATE TRIGGER t {timing} INSERT ON orders FOR EACH STATEMENT {BUMP}"),
                "SQLSTATE 0A000",
            )
            .await;
    }
    let listed = server
        .query_named_rows("SHOW TRIGGERS")
        .await
        .expect("show triggers");
    assert!(listed.is_empty(), "no trigger stored: {listed:?}");
}

/// One INSERT of three rows runs an ASYNC AFTER INSERT statement trigger once
/// while still running an ASYNC AFTER INSERT row trigger for every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_after_insert_statement_trigger_runs_once_per_statement() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION row_log {STRICT}")).await;
    setup(
        &server,
        &format!("CREATE TRIGGER t AFTER INSERT ON orders FOR EACH STATEMENT {BUMP}"),
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER row_ins AFTER INSERT ON orders FOR EACH ROW \
         BEGIN INSERT INTO row_log (id, v) VALUES (NEW.id, NEW.v); END",
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER barrier AFTER DELETE ON orders FOR EACH ROW \
         BEGIN INSERT INTO row_log (id, v) VALUES ('done', 1); END",
    )
    .await;

    exec(
        &server,
        "INSERT INTO orders (id, v) VALUES ('a', 1), ('b', 2), ('c', 3)",
    )
    .await;
    // The DELETE runs on the same collection partition after the 3 INSERT events.
    exec(&server, "DELETE FROM orders WHERE id = 'a'").await;
    wait_for(&server, "row_log", "done").await;

    assert_eq!(
        ids(&server, "row_log").await,
        vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "done".to_string()
        ]
    );
    assert_eq!(counter(&server).await, "1");
}

/// One UPDATE of two rows runs an ASYNC AFTER UPDATE statement trigger once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_after_update_statement_trigger_runs_once_per_statement() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION row_log {STRICT}")).await;
    setup(
        &server,
        &format!("CREATE TRIGGER t AFTER UPDATE ON orders FOR EACH STATEMENT {BUMP}"),
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER barrier AFTER DELETE ON orders FOR EACH ROW \
         BEGIN INSERT INTO row_log (id, v) VALUES ('done', 1); END",
    )
    .await;

    exec(
        &server,
        "INSERT INTO orders (id, v) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    exec(&server, "UPDATE orders SET v = v + 1").await;
    exec(&server, "DELETE FROM orders WHERE id = 'a'").await;
    wait_for(&server, "row_log", "done").await;

    assert_eq!(counter(&server).await, "1");
}

/// One DELETE of two rows runs an ASYNC AFTER DELETE statement trigger once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_after_delete_statement_trigger_runs_once_per_statement() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION row_log {STRICT}")).await;
    setup(
        &server,
        &format!("CREATE TRIGGER t AFTER DELETE ON orders FOR EACH STATEMENT {BUMP}"),
    )
    .await;
    exec(
        &server,
        "INSERT INTO orders (id, v) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER barrier AFTER INSERT ON orders FOR EACH ROW \
         BEGIN INSERT INTO row_log (id, v) VALUES (NEW.id, NEW.v); END",
    )
    .await;

    exec(&server, "DELETE FROM orders WHERE v > 0").await;
    exec(&server, "INSERT INTO orders (id, v) VALUES ('barrier', 9)").await;
    wait_for(&server, "row_log", "barrier").await;

    assert_eq!(counter(&server).await, "1");
}
