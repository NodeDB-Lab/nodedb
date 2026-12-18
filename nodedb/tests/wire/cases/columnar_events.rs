// SPDX-License-Identifier: BUSL-1.1

//! Wire-level tests for change streams and triggers on `engine='columnar'`
//! collections (GitHub issue #618).

use std::time::Duration;

use crate::harness::TestServer;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn poll_audit_rows(server: &TestServer, expected: usize) -> Vec<Vec<String>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows = server
            .query_rows("SELECT id, op, val FROM col_ev_audit ORDER BY id")
            .await
            .unwrap_or_else(|e| panic!("query audit: {e}"));
        if rows.len() >= expected {
            return rows;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} audit rows, got {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn columnar_change_stream_and_triggers_receive_insert_update_delete() {
    let srv = TestServer::start().await;

    exec(
        &srv,
        "CREATE COLLECTION col_ev_orders (id INT PRIMARY KEY, region TEXT, amount INT) \
         WITH (engine='columnar')",
    )
    .await;
    exec(
        &srv,
        "CREATE COLLECTION col_ev_audit (id INT PRIMARY KEY, op TEXT, val INT) \
         WITH (engine='document_strict')",
    )
    .await;

    // 1. Change stream + streaming MV on the columnar collection.
    exec(&srv, "CREATE CHANGE STREAM col_ev_stream ON col_ev_orders").await;
    exec(
        &srv,
        "CREATE MATERIALIZED VIEW col_ev_totals STREAMING AS \
         SELECT region, COUNT(*) AS cnt, SUM(amount) AS total_amount \
         FROM col_ev_stream GROUP BY region",
    )
    .await;

    // 2. AFTER INSERT / UPDATE / DELETE triggers on the columnar collection.
    exec(
        &srv,
        "CREATE TRIGGER col_ev_ins AFTER INSERT ON col_ev_orders FOR EACH ROW \
         BEGIN INSERT INTO col_ev_audit (id, op, val) VALUES (NEW.id, 'ins', NEW.amount); END",
    )
    .await;
    exec(
        &srv,
        "CREATE TRIGGER col_ev_upd AFTER UPDATE ON col_ev_orders FOR EACH ROW \
         BEGIN INSERT INTO col_ev_audit (id, op, val) VALUES (NEW.id + 100, 'upd', NEW.amount); END",
    )
    .await;
    exec(
        &srv,
        "CREATE TRIGGER col_ev_del AFTER DELETE ON col_ev_orders FOR EACH ROW \
         BEGIN INSERT INTO col_ev_audit (id, op, val) VALUES (OLD.id + 200, 'del', OLD.amount); END",
    )
    .await;

    // INSERT
    exec(
        &srv,
        "INSERT INTO col_ev_orders (id, region, amount) VALUES (1, 'us', 10), (2, 'us', 20)",
    )
    .await;

    // UPDATE
    exec(&srv, "UPDATE col_ev_orders SET amount = 25 WHERE id = 1").await;

    // DELETE
    exec(&srv, "DELETE FROM col_ev_orders WHERE id = 2").await;

    // Verify triggers fired for INSERT (1, 2), UPDATE (101), DELETE (202).
    let audit = poll_audit_rows(&srv, 4).await;
    assert_eq!(audit.len(), 4, "expected 4 audit rows, got {audit:?}");
    assert_eq!(audit[0], vec!["1", "ins", "10"]);
    assert_eq!(audit[1], vec!["2", "ins", "20"]);
    assert_eq!(audit[2], vec!["101", "upd", "25"]);
    assert_eq!(audit[3], vec!["202", "del", "20"]);

    // Verify streaming MV received the columnar change stream events (2 INSERTs + 1 UPDATE => 3, 55).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows = srv
            .query_rows("SELECT region, cnt, total_amount FROM col_ev_totals WHERE region = 'us'")
            .await
            .unwrap_or_else(|e| panic!("query streaming mv: {e}"));
        if rows.len() == 1 && rows[0][1] == "3" && rows[0][2] == "55" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "streaming mv never converged to (us, 3, 55), got {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
