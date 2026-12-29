// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire tests for `#759` — indexed range scans and
//! `ORDER BY col ASC|DESC LIMIT k` over the v2 order-preserving secondary index.

use crate::harness::TestServer;

#[tokio::test]
async fn indexed_numeric_range_and_order_by_asc_desc_limit_strict() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION r759_num (id TEXT PRIMARY KEY, n BIGINT, tag TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX idx_r759_num_n ON r759_num (n)")
        .await
        .expect("create index");

    for (id, n, tag) in [
        ("a", -100, "neg"),
        ("b", -5, "neg"),
        ("c", 0, "zero"),
        ("d", 2, "pos"),
        ("e", 10, "pos"),
        ("f", 100, "pos"),
    ] {
        server
            .exec(&format!(
                "INSERT INTO r759_num (id, n, tag) VALUES ('{id}', {n}, '{tag}')"
            ))
            .await
            .expect("insert row");
    }

    // Strict numeric order (never lexical "-100" < "-5" < "0" < "10" < "100" < "2").
    let asc = server
        .query_text("SELECT id FROM r759_num WHERE n IS NOT NULL ORDER BY n ASC LIMIT 3")
        .await
        .expect("order asc");
    assert_eq!(asc, vec!["a", "b", "c"]);

    let desc = server
        .query_text("SELECT id FROM r759_num WHERE n IS NOT NULL ORDER BY n DESC LIMIT 3")
        .await
        .expect("order desc");
    assert_eq!(desc, vec!["f", "e", "d"]);

    let gt = server
        .query_text("SELECT id FROM r759_num WHERE n > 2 ORDER BY n ASC LIMIT 10")
        .await
        .expect("gt");
    assert_eq!(gt, vec!["e", "f"]);

    let gte = server
        .query_text("SELECT id FROM r759_num WHERE n >= 2 ORDER BY n ASC LIMIT 10")
        .await
        .expect("gte");
    assert_eq!(gte, vec!["d", "e", "f"]);

    let lt = server
        .query_text("SELECT id FROM r759_num WHERE n < 0 ORDER BY n ASC LIMIT 10")
        .await
        .expect("lt");
    assert_eq!(lt, vec!["a", "b"]);

    let lte = server
        .query_text("SELECT id FROM r759_num WHERE n <= 0 ORDER BY n DESC LIMIT 10")
        .await
        .expect("lte");
    assert_eq!(lte, vec!["c", "b", "a"]);

    let between = server
        .query_text("SELECT id FROM r759_num WHERE n BETWEEN -5 AND 10 ORDER BY n ASC")
        .await
        .expect("between");
    assert_eq!(between, vec!["b", "c", "d", "e"]);

    let explain = server
        .query_text("EXPLAIN SELECT id FROM r759_num WHERE n IS NOT NULL ORDER BY n DESC LIMIT 3")
        .await
        .expect("explain");
    let joined = explain.join("\n");
    assert!(
        joined.contains("RangeScan"),
        "expected RangeScan in EXPLAIN, got:\n{joined}"
    );

    let empty_between = server
        .query_text("SELECT id FROM r759_num WHERE n BETWEEN 10 AND -5")
        .await
        .expect("reversed between");
    assert!(empty_between.is_empty());
}

#[tokio::test]
async fn indexed_text_range_and_desc_limit_schemaless() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION r759_txt")
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX idx_r759_txt_ts ON r759_txt (ts)")
        .await
        .expect("create index");

    for (id, ts) in [
        ("t1", "2025-01-01T00:00:00Z"),
        ("t2", "2025-06-15T12:30:00Z"),
        ("t3", "2025-12-31T23:59:59Z"),
        ("t4", "2026-03-01T08:00:00Z"),
    ] {
        server
            .exec(&format!(
                "INSERT INTO r759_txt (id, ts) VALUES ('{id}', '{ts}')"
            ))
            .await
            .expect("insert row");
    }

    let desc = server
        .query_text("SELECT id FROM r759_txt WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 2")
        .await
        .expect("text desc limit");
    assert_eq!(desc, vec!["t4", "t3"]);

    let between = server
        .query_text(
            "SELECT id FROM r759_txt \
             WHERE ts BETWEEN '2025-06-01T00:00:00Z' AND '2025-12-31T23:59:59Z' \
             ORDER BY ts ASC",
        )
        .await
        .expect("text between");
    assert_eq!(between, vec!["t2", "t3"]);

    let explain = server
        .query_text("EXPLAIN SELECT id FROM r759_txt WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 2")
        .await
        .expect("explain");
    let joined = explain.join("\n");
    assert!(
        joined.contains("RangeScan"),
        "expected RangeScan in EXPLAIN, got:\n{joined}"
    );
}

#[tokio::test]
async fn indexed_range_excludes_nulls_and_applies_residual_filter() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION r759_null (id TEXT PRIMARY KEY, n BIGINT, tag TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX idx_r759_null_n ON r759_null (n)")
        .await
        .expect("create index");

    server
        .exec("INSERT INTO r759_null (id, n, tag) VALUES ('n1', NULL, 'keep')")
        .await
        .expect("insert null");
    server
        .exec("INSERT INTO r759_null (id, n, tag) VALUES ('a', 5, 'keep')")
        .await
        .expect("insert 5");
    server
        .exec("INSERT INTO r759_null (id, n, tag) VALUES ('b', 10, 'skip')")
        .await
        .expect("insert 10");
    server
        .exec("INSERT INTO r759_null (id, n, tag) VALUES ('c', 20, 'keep')")
        .await
        .expect("insert 20");

    let filtered = server
        .query_text("SELECT id FROM r759_null WHERE n > 0 AND tag = 'keep' ORDER BY n DESC LIMIT 2")
        .await
        .expect("filtered range");
    assert_eq!(filtered, vec!["c", "a"]);
}
