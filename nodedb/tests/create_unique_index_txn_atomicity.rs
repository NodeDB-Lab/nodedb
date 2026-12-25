// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for transaction atomicity of `CREATE UNIQUE INDEX` (#695):
//! - Pre-existing duplicate: fails with `23505`, leaves 0 rows in `log` and no
//!   orphan index.
//! - Concurrent duplicate inserted between statement time and `COMMIT`:
//!   `COMMIT` fails with `23505`, rolls back sibling writes in `log`, and
//!   leaves no orphan index.
//! - Happy path: commits sibling writes and index as `Ready`, enforcing
//!   uniqueness on subsequent inserts.

use nodedb_test_support::pgwire_harness::TestServer;

fn has_unique_violation(err: &str) -> bool {
    err.contains("23505") || err.to_ascii_lowercase().contains("duplicate")
}

async fn exec_client(client: &tokio_postgres::Client, sql: &str) -> Result<(), String> {
    client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        if let Some(db) = e.as_db_error() {
            format!("{}: {}", db.code().code(), db.message())
        } else {
            e.to_string()
        }
    })
}

async fn index_names_for(srv: &TestServer, table: &str) -> Vec<String> {
    let rows = srv
        .query_rows(&format!("SHOW INDEXES ON {table}"))
        .await
        .unwrap_or_default();
    rows.into_iter()
        .filter_map(|r| r.into_iter().next())
        .collect()
}

#[tokio::test]
async fn create_unique_index_preexisting_dup_rolls_back_sibling_writes() {
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION items (id INTEGER PRIMARY KEY, sku TEXT)")
        .await
        .expect("create items");
    srv.exec("CREATE COLLECTION log (id INTEGER PRIMARY KEY, msg TEXT)")
        .await
        .expect("create log");
    srv.exec("INSERT INTO items (id, sku) VALUES (1, 'dup')")
        .await
        .expect("insert first dup");
    srv.exec("INSERT INTO items (id, sku) VALUES (2, 'dup')")
        .await
        .expect("insert second dup");

    srv.exec("BEGIN").await.expect("begin");
    srv.exec("INSERT INTO log (id, msg) VALUES (1, 'must-not-persist')")
        .await
        .expect("insert sibling log row");
    let create_res = srv
        .exec("CREATE UNIQUE INDEX idx_items_sku ON items (sku)")
        .await;
    let commit_res = srv.exec("COMMIT").await;

    // Statement fails fast with 23505 (PostgreSQL semantics); subsequent COMMIT
    // rolls back the aborted block. If a transport ever defers the failure to
    // COMMIT, COMMIT itself must report 23505.
    match (create_res, commit_res) {
        (Err(e), _) => assert!(has_unique_violation(&e), "expected 23505, got: {e}"),
        (Ok(()), Err(e)) => assert!(has_unique_violation(&e), "expected 23505, got: {e}"),
        (Ok(()), Ok(())) => panic!("CREATE UNIQUE INDEX on duplicate rows must fail with 23505"),
    }

    let log_rows = srv
        .query_rows("SELECT id FROM log")
        .await
        .expect("select log");
    assert!(
        log_rows.is_empty(),
        "sibling write in log must not persist after 23505: {log_rows:?}"
    );

    let indexes = index_names_for(&srv, "items").await;
    assert!(
        !indexes.iter().any(|n| n == "idx_items_sku"),
        "failed unique index must not remain cataloged: {indexes:?}"
    );
}

#[tokio::test]
async fn create_unique_index_concurrent_dup_before_commit_aborts_atomically() {
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION items (id INTEGER PRIMARY KEY, sku TEXT)")
        .await
        .expect("create items");
    srv.exec("CREATE COLLECTION log (id INTEGER PRIMARY KEY, msg TEXT)")
        .await
        .expect("create log");
    srv.exec("INSERT INTO items (id, sku) VALUES (1, 'same')")
        .await
        .expect("insert initial row");

    let (session_b, _bg_b) = srv
        .connect_as("nodedb", "")
        .await
        .expect("connect second session");

    srv.exec("BEGIN").await.expect("begin session A");
    srv.exec("INSERT INTO log (id, msg) VALUES (1, 'sibling')")
        .await
        .expect("insert sibling log row");
    srv.exec("CREATE UNIQUE INDEX idx_items_sku ON items (sku)")
        .await
        .expect("statement-time unique check passes with one row");

    exec_client(&session_b, "INSERT INTO items (id, sku) VALUES (2, 'same')")
        .await
        .expect("session B inserts concurrent duplicate before A commits");

    let commit_err = srv
        .exec("COMMIT")
        .await
        .expect_err("COMMIT must abort with 23505 when concurrent duplicate exists");
    assert!(
        has_unique_violation(&commit_err),
        "expected 23505 on COMMIT, got: {commit_err}"
    );

    let log_rows = srv
        .query_rows("SELECT id FROM log")
        .await
        .expect("select log");
    assert!(
        log_rows.is_empty(),
        "sibling write in log must roll back when COMMIT returns 23505: {log_rows:?}"
    );

    let indexes = index_names_for(&srv, "items").await;
    assert!(
        !indexes.iter().any(|n| n == "idx_items_sku"),
        "aborted unique index must not remain cataloged: {indexes:?}"
    );
}

#[tokio::test]
async fn create_unique_index_happy_path_commits_ready_and_enforces_uniqueness() {
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION items (id INTEGER PRIMARY KEY, sku TEXT)")
        .await
        .expect("create items");
    srv.exec("CREATE COLLECTION log (id INTEGER PRIMARY KEY, msg TEXT)")
        .await
        .expect("create log");
    srv.exec("INSERT INTO items (id, sku) VALUES (1, 'a')")
        .await
        .expect("insert row 1");
    srv.exec("INSERT INTO items (id, sku) VALUES (2, 'b')")
        .await
        .expect("insert row 2");

    srv.exec("BEGIN").await.expect("begin");
    srv.exec("INSERT INTO log (id, msg) VALUES (1, 'persisted')")
        .await
        .expect("insert sibling log row");
    srv.exec("CREATE UNIQUE INDEX idx_items_sku ON items (sku)")
        .await
        .expect("create unique index");
    srv.exec("COMMIT").await.expect("commit");

    let log_rows = srv
        .query_rows("SELECT id FROM log")
        .await
        .expect("select log");
    assert_eq!(log_rows, vec![vec!["1".to_string()]]);

    let dup_err = srv
        .exec("INSERT INTO items (id, sku) VALUES (3, 'a')")
        .await
        .expect_err("Ready unique index must reject duplicate insert");
    assert!(
        has_unique_violation(&dup_err),
        "expected 23505 on duplicate insert, got: {dup_err}"
    );

    srv.exec("INSERT INTO items (id, sku) VALUES (3, 'c')")
        .await
        .expect("distinct value insert succeeds");
}
