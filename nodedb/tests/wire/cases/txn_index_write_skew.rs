// SPDX-License-Identifier: BUSL-1.1

//! Regression test for `#758`: serializable transactions must detect a
//! concurrent update to an unindexed column of a row read through a secondary
//! index (no write skew).

use crate::harness::TestServer;

async fn exec_client(client: &tokio_postgres::Client, sql: &str) -> Result<(), String> {
    client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        if let Some(db) = e.as_db_error() {
            format!("{}: {}", db.code().code(), db.message())
        } else {
            e.to_string()
        }
    })
}

#[tokio::test]
async fn secondary_index_write_skew_aborts_second_commit_with_40001() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION s_skew \
             (id TEXT PRIMARY KEY, worker TEXT NOT NULL, a BIGINT NOT NULL, b BIGINT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX s_skew_w ON s_skew (worker)")
        .await
        .expect("create index");
    server
        .exec("INSERT INTO s_skew (id, worker, a, b) VALUES ('old', 'w', 0, 10)")
        .await
        .expect("seed row");

    let (session_b, _bg_b) = server
        .connect_as("nodedb", "")
        .await
        .expect("connect second session");

    // Both sessions read 'old' through the secondary index on `worker`.
    server.exec("BEGIN").await.expect("begin A");
    let rows_a = server
        .query_rows("SELECT id, a, b FROM s_skew WHERE worker = 'w'")
        .await
        .expect("select A");
    assert_eq!(rows_a.len(), 1);

    exec_client(&session_b, "BEGIN").await.expect("begin B");
    session_b
        .simple_query("SELECT id, a, b FROM s_skew WHERE worker = 'w'")
        .await
        .expect("select B");

    // A inserts a new row; B updates an UNINDEXED column (`b`) on 'old'.
    server
        .exec("INSERT INTO s_skew (id, worker, a, b) VALUES ('new', 'w', 20, 40)")
        .await
        .expect("insert A");
    exec_client(&session_b, "UPDATE s_skew SET b = 30 WHERE id = 'old'")
        .await
        .expect("update B");
    exec_client(&session_b, "COMMIT").await.expect("commit B");

    let err = server
        .exec("COMMIT")
        .await
        .expect_err("second COMMIT must abort with 40001 on write skew");
    assert!(
        err.contains("40001"),
        "expected SQLSTATE 40001 on write skew, got: {err}"
    );
}
