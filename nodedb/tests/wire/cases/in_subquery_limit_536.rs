// SPDX-License-Identifier: BUSL-1.1

//! Regression for GitHub issue #536: `WHERE col IN / NOT IN (SELECT ...)` and
//! `EXISTS (SELECT ...)` must honor inner `LIMIT`, `OFFSET`, `ORDER BY`,
//! `DISTINCT`, and computed/aliased projections across Document (strict and
//! schemaless), Columnar, and Key-Value collections, for self-subqueries,
//! cross-collection subqueries, `NOT IN` NULL semantics, and `INSERT ... SELECT`.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql)
            .await
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    }
}

async fn col0(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

fn strs(values: &[&str]) -> Vec<String> {
    values.iter().map(|s| (*s).to_string()).collect()
}

async fn assert_col0_cases(srv: &TestServer, cases: &[(&str, &[&str])]) {
    for (sql, expected) in cases {
        assert_eq!(col0(srv, sql).await, strs(expected), "SQL: {sql}");
    }
}

async fn verify_issue_repro_and_engines(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION w (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "INSERT INTO w (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "CREATE COLLECTION wi (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "CREATE COLLECTION w2",
            "INSERT INTO w2 (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "CREATE COLLECTION w3 (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
            "INSERT INTO w3 (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "CREATE COLLECTION w4 (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
            "INSERT INTO w4 (key, value) VALUES ('a', '1'), ('b', '2'), ('c', '3')",
            "INSERT INTO wi (id, n) SELECT id, n FROM w WHERE id IN (SELECT id FROM w ORDER BY id LIMIT 1)",
            "CREATE COLLECTION wi_col (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "INSERT INTO wi_col (id, n) SELECT id, n FROM w3 WHERE id IN (SELECT id FROM w3 WHERE n > 1 ORDER BY n DESC LIMIT 1)",
            "CREATE COLLECTION wi_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='document_strict')",
            "INSERT INTO wi_kv (key, value) SELECT key, value FROM w4 WHERE key IN (SELECT key FROM w4 ORDER BY key LIMIT 1)",
        ],
    )
    .await;

    let one_unordered = col0(
        srv,
        "SELECT id FROM w WHERE id IN (SELECT id FROM w LIMIT 1)",
    )
    .await;
    assert_eq!(
        one_unordered.len(),
        1,
        "LIMIT 1 without ORDER BY: {one_unordered:?}"
    );
    assert!(matches!(one_unordered[0].as_str(), "a" | "b" | "c"));

    let one_col = col0(
        srv,
        "SELECT id FROM w3 WHERE id IN (SELECT id FROM w3 LIMIT 1)",
    )
    .await;
    assert_eq!(one_col.len(), 1, "columnar LIMIT 1: {one_col:?}");
    let one_kv = col0(
        srv,
        "SELECT key FROM w4 WHERE key IN (SELECT key FROM w4 LIMIT 1)",
    )
    .await;
    assert_eq!(one_kv.len(), 1, "kv LIMIT 1: {one_kv:?}");

    assert_col0_cases(
        srv,
        &[
            // document_strict
            ("SELECT id FROM w WHERE id IN (SELECT id FROM w ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w WHERE id IN (SELECT id FROM w ORDER BY id OFFSET 2)", &["c"]),
            ("SELECT id FROM w WHERE id IN (SELECT id FROM w WHERE n > 1 ORDER BY n DESC LIMIT 1)", &["c"]),
            ("SELECT id FROM w WHERE id NOT IN (SELECT id FROM w ORDER BY id LIMIT 1) ORDER BY id", &["b", "c"]),
            ("SELECT id FROM w WHERE id NOT IN (SELECT id FROM w WHERE n > 1 ORDER BY n DESC LIMIT 1) ORDER BY id", &["a", "b"]),
            ("SELECT id FROM w WHERE id IN (SELECT DISTINCT id FROM w ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w WHERE id IN (SELECT id FROM w GROUP BY id ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w WHERE id IN (SELECT s.id FROM (SELECT id FROM w ORDER BY id LIMIT 1) s)", &["a"]),
            ("WITH s AS (SELECT id FROM w ORDER BY id LIMIT 1) SELECT id FROM w WHERE id IN (SELECT id FROM s)", &["a"]),
            ("SELECT id FROM wi ORDER BY id", &["a"]),
            // aliased/computed projections & combined LIMIT+OFFSET
            ("SELECT id FROM w WHERE id IN (SELECT id AS k FROM w) ORDER BY id", &["a", "b", "c"]),
            ("SELECT id FROM w WHERE id IN (SELECT id AS k FROM w ORDER BY n DESC LIMIT 1)", &["c"]),
            ("SELECT id FROM w WHERE id NOT IN (SELECT id AS k FROM w ORDER BY n DESC LIMIT 1) ORDER BY id", &["a", "b"]),
            ("SELECT id FROM w WHERE id IN (SELECT id FROM w ORDER BY id LIMIT 1 OFFSET 1)", &["b"]),
            ("SELECT id FROM w WHERE n IN (SELECT n + 1 AS v FROM w ORDER BY n LIMIT 2) ORDER BY id", &["b", "c"]),
            ("SELECT id FROM w WHERE n IN (SELECT DISTINCT n + 1 AS v FROM w ORDER BY v LIMIT 1 OFFSET 1)", &["c"]),
            // document_schemaless & cross-collection
            ("SELECT id FROM w2 WHERE id IN (SELECT id FROM w2 ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w2 WHERE id IN (SELECT id FROM w2 ORDER BY id OFFSET 2)", &["c"]),
            ("SELECT id FROM w2 WHERE id NOT IN (SELECT id FROM w2 WHERE n > 1 ORDER BY n DESC LIMIT 1) ORDER BY id", &["a", "b"]),
            ("SELECT id FROM w2 WHERE id IN (SELECT DISTINCT id FROM w2 ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w2 WHERE id IN (SELECT s.id FROM (SELECT id FROM w2 ORDER BY id LIMIT 1) s)", &["a"]),
            ("WITH s AS (SELECT id FROM w2 ORDER BY id LIMIT 1) SELECT id FROM w2 WHERE id IN (SELECT id FROM s)", &["a"]),
            ("SELECT id FROM w WHERE id IN (SELECT id FROM w2 ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w2 WHERE id IN (SELECT id FROM w WHERE n > 1 ORDER BY n DESC LIMIT 1)", &["c"]),
            // columnar
            ("SELECT id FROM w3 WHERE id IN (SELECT id FROM w3 ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w3 WHERE id IN (SELECT id AS k FROM w3 ORDER BY n DESC LIMIT 1)", &["c"]),
            ("SELECT id FROM w3 WHERE id IN (SELECT id FROM w3 ORDER BY id OFFSET 2)", &["c"]),
            ("SELECT id FROM w3 WHERE id IN (SELECT id FROM w3 WHERE n > 1 ORDER BY n DESC LIMIT 1)", &["c"]),
            ("SELECT id FROM w3 WHERE id NOT IN (SELECT id FROM w3 ORDER BY id LIMIT 1) ORDER BY id", &["b", "c"]),
            ("SELECT id FROM w3 WHERE id IN (SELECT DISTINCT id FROM w3 ORDER BY id LIMIT 1)", &["a"]),
            ("SELECT id FROM w3 WHERE n IN (SELECT DISTINCT n + 1 AS v FROM w3 ORDER BY v LIMIT 1 OFFSET 1)", &["c"]),
            ("SELECT id FROM w3 WHERE id IN (SELECT s.id FROM (SELECT id FROM w3 ORDER BY id LIMIT 1) s)", &["a"]),
            ("WITH s AS (SELECT id FROM w3 ORDER BY id LIMIT 1) SELECT id FROM w3 WHERE id IN (SELECT id FROM s)", &["a"]),
            ("SELECT id FROM wi_col ORDER BY id", &["c"]),
            // kv
            ("SELECT key FROM w4 WHERE key IN (SELECT key FROM w4 ORDER BY key LIMIT 1)", &["a"]),
            ("SELECT key FROM w4 WHERE key IN (SELECT key AS k FROM w4 ORDER BY value DESC LIMIT 1)", &["c"]),
            ("SELECT key FROM w4 WHERE key IN (SELECT key FROM w4 ORDER BY key OFFSET 2)", &["c"]),
            ("SELECT key FROM w4 WHERE key IN (SELECT key FROM w4 WHERE value > '1' ORDER BY value DESC LIMIT 1)", &["c"]),
            ("SELECT key FROM w4 WHERE key NOT IN (SELECT key FROM w4 ORDER BY key LIMIT 1) ORDER BY key", &["b", "c"]),
            ("SELECT key FROM w4 WHERE key IN (SELECT DISTINCT key FROM w4 ORDER BY key LIMIT 1)", &["a"]),
            ("SELECT key FROM w4 WHERE key IN (SELECT s.key FROM (SELECT key FROM w4 ORDER BY key LIMIT 1) s)", &["a"]),
            ("WITH s AS (SELECT key FROM w4 ORDER BY key LIMIT 1) SELECT key FROM w4 WHERE key IN (SELECT key FROM s)", &["a"]),
            ("SELECT key FROM wi_kv ORDER BY key", &["a"]),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_subquery_limit_offset_all_engines() {
    let srv = TestServer::start().await;
    verify_issue_repro_and_engines(&srv).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_subquery_limit_offset_multicore() {
    let srv = TestServer::start_multicores(4).await;
    verify_issue_repro_and_engines(&srv).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_subquery_empty_bounds_null_semantics_distinct_index_and_exists() {
    let server = TestServer::start().await;
    let srv = &server;
    exec_all(
        srv,
        &[
            "CREATE COLLECTION items (id TEXT PRIMARY KEY, tag TEXT) WITH (engine='document_strict')",
            "INSERT INTO items (id, tag) VALUES ('i1', 'x'), ('i2', 'y'), ('i3', NULL)",
            "CREATE COLLECTION refs (id TEXT PRIMARY KEY, ord INT, tag TEXT) WITH (engine='document_strict')",
            "INSERT INTO refs (id, ord, tag) VALUES ('r1', 1, 'x'), ('r2', 2, NULL)",
            "CREATE COLLECTION dup_idx (id TEXT PRIMARY KEY, status TEXT, tag TEXT) WITH (engine='document_strict')",
            "CREATE INDEX idx_status ON dup_idx (status)",
            "INSERT INTO dup_idx (id, status, tag) VALUES ('d1', 'ok', 'x'), ('d2', 'ok', 'x'), ('d3', 'ok', 'y')",
            "CREATE COLLECTION orders_ex (k TEXT PRIMARY KEY, cust_id TEXT) WITH (engine='document_strict')",
            "INSERT INTO orders_ex (k, cust_id) VALUES ('o1', 'i1'), ('o2', 'i1'), ('o3', 'i2')",
        ],
    )
    .await;

    assert_col0_cases(
        srv,
        &[
            // Empty bounds (LIMIT 0 and OFFSET past end) for IN and NOT IN (including NULL outer rows).
            ("SELECT id FROM items WHERE id IN (SELECT id FROM items LIMIT 0)", &[]),
            ("SELECT id FROM items WHERE id IN (SELECT id FROM items OFFSET 10)", &[]),
            ("SELECT id FROM items WHERE tag NOT IN (SELECT tag FROM refs LIMIT 0) ORDER BY id", &["i1", "i2", "i3"]),
            ("SELECT id FROM items WHERE tag NOT IN (SELECT tag FROM refs OFFSET 10) ORDER BY id", &["i1", "i2", "i3"]),
            // NOT IN NULL semantics apply to post-LIMIT/OFFSET rows, not the whole table.
            ("SELECT id FROM items WHERE tag NOT IN (SELECT tag FROM refs ORDER BY ord ASC LIMIT 1) ORDER BY id", &["i2"]),
            ("SELECT id FROM items WHERE tag NOT IN (SELECT tag FROM refs ORDER BY ord DESC LIMIT 1)", &[]),
            // DISTINCT over indexed filter deduplicates before LIMIT.
            ("SELECT DISTINCT tag FROM dup_idx WHERE status = 'ok' ORDER BY tag LIMIT 2", &["x", "y"]),
            ("SELECT id FROM items WHERE tag IN (SELECT DISTINCT tag FROM dup_idx WHERE status = 'ok' ORDER BY tag LIMIT 2) ORDER BY id", &["i1", "i2"]),
            ("SELECT id FROM items WHERE tag IN (SELECT DISTINCT tag AS t FROM dup_idx WHERE status = 'ok' ORDER BY t LIMIT 1 OFFSET 1) ORDER BY id", &["i2"]),
            // Uncorrelated EXISTS / NOT EXISTS with LIMIT 0, OFFSET past end, and ORDER BY LIMIT 1.
            ("SELECT id FROM items WHERE EXISTS (SELECT 1 FROM refs LIMIT 0)", &[]),
            ("SELECT id FROM items WHERE NOT EXISTS (SELECT 1 FROM refs LIMIT 0) ORDER BY id", &["i1", "i2", "i3"]),
            ("SELECT id FROM items WHERE EXISTS (SELECT 1 FROM refs OFFSET 10)", &[]),
            ("SELECT id FROM items WHERE EXISTS (SELECT 1 FROM refs ORDER BY ord LIMIT 1) ORDER BY id", &["i1", "i2", "i3"]),
            // Correlated EXISTS with LIMIT 1 evaluates per outer row; LIMIT 0 yields nothing.
            ("SELECT i.id FROM items i WHERE EXISTS (SELECT 1 FROM orders_ex o WHERE o.cust_id = i.id LIMIT 1) ORDER BY i.id", &["i1", "i2"]),
            ("SELECT i.id FROM items i WHERE EXISTS (SELECT 1 FROM orders_ex o WHERE o.cust_id = i.id LIMIT 0)", &[]),
        ],
    )
    .await;

    srv.expect_error(
        "SELECT i.id FROM items i WHERE EXISTS (SELECT 1 FROM orders_ex o WHERE o.cust_id = i.id OFFSET 1)",
        "0A000",
    )
    .await;

    // Inside BEGIN..COMMIT with staged writes: subquery sees staged top-1 row.
    exec_all(
        srv,
        &["BEGIN", "INSERT INTO items (id, tag) VALUES ('i4', 'z')"],
    )
    .await;
    assert_eq!(
        col0(
            srv,
            "SELECT id FROM items WHERE id IN (SELECT id FROM items ORDER BY id DESC LIMIT 1)",
        )
        .await,
        strs(&["i4"]),
    );
    srv.exec("COMMIT").await.expect("COMMIT");
}
