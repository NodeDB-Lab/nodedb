// SPDX-License-Identifier: BUSL-1.1

//! Regression test for #679: COMMIT after CREATE COLLECTION + INSERT in one txn.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_create_columnar_and_insert_commits() {
    let server = TestServer::start().await;

    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE COLLECTION metrics (id TEXT PRIMARY KEY, n INTEGER) WITH (engine='columnar')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO metrics (id, n) VALUES ('a', 1), ('b', 2)")
        .await
        .unwrap();
    server
        .exec("UPDATE metrics SET n = 10 WHERE id = 'a'")
        .await
        .unwrap();
    server
        .exec("DELETE FROM metrics WHERE id = 'b'")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let rows = server
        .query_rows("SELECT id, n FROM metrics ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_create_columnar_bitemporal_and_sibling_engines_commit() {
    let server = TestServer::start().await;

    // Columnar bitemporal
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "CREATE COLLECTION bt_metrics (id TEXT PRIMARY KEY, n INTEGER) \
             WITH (engine='columnar', bitemporal=true)",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO bt_metrics (id, n) VALUES ('a', 1)")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();
    assert_eq!(
        server
            .query_rows("SELECT id FROM bt_metrics")
            .await
            .unwrap()
            .len(),
        1
    );

    // Spatial
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "CREATE COLLECTION places (id TEXT PRIMARY KEY, loc GEOMETRY) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO places (id, loc) VALUES ('p1', 'POINT(1 2)')")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();
    assert_eq!(
        server
            .query_rows("SELECT id FROM places")
            .await
            .unwrap()
            .len(),
        1
    );

    // Timeseries
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "CREATE COLLECTION ts_events (ts TIMESTAMP, val DOUBLE) \
             WITH (engine='timeseries')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO ts_events (ts, val) VALUES ('2026-01-01T00:00:00Z', 1.5)")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();
    assert_eq!(
        server
            .query_rows("SELECT val FROM ts_events")
            .await
            .unwrap()
            .len(),
        1
    );

    // KV
    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE COLLECTION kv_items (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO kv_items (k, v) VALUES ('k1', 'v1')")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();
    assert_eq!(
        server
            .query_rows("SELECT k FROM kv_items")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_create_columnar_savepoint_and_rollback() {
    let server = TestServer::start().await;

    // ROLLBACK leaves no phantom collection.
    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE COLLECTION rolled_back (id TEXT PRIMARY KEY, n INTEGER) WITH (engine='columnar')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO rolled_back (id, n) VALUES ('a', 1)")
        .await
        .unwrap();
    server.exec("ROLLBACK").await.unwrap();
    server
        .expect_error("SELECT * FROM rolled_back", "42P01")
        .await;

    // SAVEPOINT + ROLLBACK TO SAVEPOINT + COMMIT.
    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE COLLECTION sp_col (id TEXT PRIMARY KEY, n INTEGER) WITH (engine='columnar')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO sp_col (id, n) VALUES ('keep', 1)")
        .await
        .unwrap();
    server.exec("SAVEPOINT sp1").await.unwrap();
    server
        .exec("INSERT INTO sp_col (id, n) VALUES ('drop_me', 2)")
        .await
        .unwrap();
    server.exec("ROLLBACK TO SAVEPOINT sp1").await.unwrap();
    server.exec("COMMIT").await.unwrap();

    let rows = server
        .query_rows("SELECT id FROM sp_col ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
}
