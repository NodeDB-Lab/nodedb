// SPDX-License-Identifier: BUSL-1.1

//! Post-image `CHECK` constraint enforcement across all DML write paths (#468).
//!
//! Covers Shape A (`UPDATE ... WHERE` without updating constrained peer
//! columns), Shape B (`UPDATE` with computed expressions in `SET`), Shape C
//! (`INSERT ... ON CONFLICT DO UPDATE`), multi-row `INSERT` / `UPSERT` /
//! `ON CONFLICT`, `INSERT ... SELECT`, `UPDATE ... FROM`, `MERGE INTO`,
//! PostgreSQL `NULL` (`UNKNOWN`) and evaluation-error SQLSTATE semantics,
//! explicit transactions, and all five query transports.

use futures::{SinkExt, StreamExt};
use nodedb_test_support::native_harness::{open_trust_session, send_sql};
use nodedb_types::protocol::NativeResponse;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use crate::harness::TestServer;

const CHECK_ERR: &str = "23514";
const DIV_ZERO_ERR: &str = "22012";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e}"));
}

async fn setup_range_table(server: &TestServer, name: &str, cname: &str, strict: bool) {
    let ddl = if strict {
        format!(
            "CREATE COLLECTION {name} \
             (id TEXT PRIMARY KEY, grp INT, lo INT, hi INT) WITH (engine='document_strict')"
        )
    } else {
        format!("CREATE COLLECTION {name}")
    };
    exec(server, &ddl).await;
    exec(
        server,
        &format!("ALTER COLLECTION {name} ADD CONSTRAINT {cname} CHECK (NEW.lo <= NEW.hi)"),
    )
    .await;
}

async fn row_glh(server: &TestServer, table: &str, id: &str) -> Vec<String> {
    server
        .query_text_joined(&format!(
            "SELECT grp, lo, hi FROM {table} WHERE id = '{id}'"
        ))
        .await
        .unwrap_or_else(|e| panic!("read {table}.{id}: {e}"))
}

async fn assert_pg_err(server: &TestServer, sql: &str, expected_code: &str, needle: &str) {
    let err = server
        .client
        .simple_query(sql)
        .await
        .expect_err(&format!("{sql} must fail with SQLSTATE {expected_code}"));
    let db_err = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql} returned non-DbError: {err}"));
    assert_eq!(
        db_err.code().code(),
        expected_code,
        "{sql}: expected {expected_code}, got {} ({})",
        db_err.code().code(),
        db_err.message()
    );
    if !needle.is_empty() {
        assert!(
            db_err.message().contains(needle),
            "{sql}: expected {needle:?} in {}",
            db_err.message()
        );
    }
}

async fn assert_chk(server: &TestServer, sql: &str, cname: &str) {
    assert_pg_err(server, sql, CHECK_ERR, cname).await;
}

async fn ndjson_query(server: &TestServer, sql: &str) -> (u16, String) {
    let resp = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/v1/query/stream",
            server.http_port
        ))
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .unwrap_or_else(|e| panic!("POST /v1/query/stream {sql}: {e}"));
    let status = resp.status().as_u16();
    (status, resp.text().await.unwrap_or_default())
}

async fn ws_query(server: &TestServer, sql: &str) -> Value {
    let url = format!("ws://127.0.0.1:{}/v1/ws", server.http_port);
    let (mut ws, _) = tokio_tungstenite::connect_async(url)
        .await
        .expect("connect WebSocket RPC");
    let req = serde_json::json!({ "id": 1, "method": "query", "params": { "sql": sql } });
    ws.send(Message::Text(req.to_string().into()))
        .await
        .unwrap_or_else(|e| panic!("ws send {sql}: {e}"));
    loop {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(30), ws.next())
            .await
            .unwrap_or_else(|_| panic!("ws timeout for {sql}"))
            .unwrap_or_else(|| panic!("ws closed for {sql}"))
            .unwrap_or_else(|e| panic!("ws read for {sql}: {e}"));
        let Message::Text(text) = msg else {
            continue;
        };
        let frame: Value = serde_json::from_str(&text)
            .unwrap_or_else(|e| panic!("ws json for {sql}: {e}: {text}"));
        if frame["id"] == 1 {
            return frame;
        }
    }
}

async fn native_query(server: &TestServer, sql: &str) -> NativeResponse {
    let mut stream = open_trust_session(server.native_port, "nodedb").await;
    send_sql(&mut stream, 2, sql).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shape_a_predicate_update_evaluates_post_image_on_strict_and_schemaless() {
    let server = TestServer::start().await;
    setup_range_table(&server, "ca", "ca_range", true).await;
    exec(
        &server,
        "INSERT INTO ca (id, grp, lo, hi) VALUES ('a', 1, 10, 20), ('b', 2, 5, 10)",
    )
    .await;

    // Shape A: partial SET updates hi while reading stored lo=10 from disk.
    assert_chk(&server, "UPDATE ca SET hi = 0 WHERE grp = 1", "ca_range").await;
    assert_eq!(row_glh(&server, "ca", "a").await, ["1\t10\t20"]);

    // Conforming control and zero-match predicate succeed.
    exec(&server, "UPDATE ca SET hi = 15 WHERE grp = 1").await;
    assert_eq!(row_glh(&server, "ca", "a").await, ["1\t10\t15"]);
    exec(&server, "UPDATE ca SET hi = 0 WHERE grp = 999").await;

    // Multi-row predicate UPDATE: row 'c' passes (1 <= 5), row 'a' fails (10 <= 5).
    exec(
        &server,
        "INSERT INTO ca (id, grp, lo, hi) VALUES ('c', 1, 1, 10)",
    )
    .await;
    assert_chk(&server, "UPDATE ca SET hi = 5 WHERE grp = 1", "ca_range").await;
    assert_eq!(row_glh(&server, "ca", "a").await, ["1\t10\t15"]);
    assert_eq!(row_glh(&server, "ca", "c").await, ["1\t1\t10"]);

    // Same Shape A enforcement on schemaless document collections.
    setup_range_table(&server, "cs", "cs_range", false).await;
    exec(
        &server,
        "INSERT INTO cs (id, grp, lo, hi) VALUES ('a', 1, 10, 20)",
    )
    .await;
    assert_chk(&server, "UPDATE cs SET hi = 0 WHERE grp = 1", "cs_range").await;
    assert_eq!(row_glh(&server, "cs", "a").await, ["1\t10\t20"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shape_b_expression_set_evaluates_post_image() {
    let server = TestServer::start().await;
    setup_range_table(&server, "cb", "cb_range", true).await;
    exec(
        &server,
        "INSERT INTO cb (id, grp, lo, hi) VALUES ('a', 1, 10, 20), ('b', 1, 5, 5)",
    )
    .await;

    // Shape B: expression evaluates hi = 20 - 100 = -80, violating 10 <= -80.
    assert_chk(
        &server,
        "UPDATE cb SET hi = hi - 100 WHERE id = 'a'",
        "cb_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cb", "a").await, ["1\t10\t20"]);

    // Conforming computed expression passes.
    exec(&server, "UPDATE cb SET hi = hi + 5 WHERE id = 'a'").await;
    assert_eq!(row_glh(&server, "cb", "a").await, ["1\t10\t25"]);

    // Multi-column swap violating post-image fails cleanly; equal swap succeeds.
    assert_chk(
        &server,
        "UPDATE cb SET lo = hi + 1, hi = lo WHERE id = 'a'",
        "cb_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cb", "a").await, ["1\t10\t25"]);

    exec(&server, "UPDATE cb SET lo = hi, hi = lo WHERE id = 'b'").await;
    assert_eq!(row_glh(&server, "cb", "b").await, ["1\t5\t5"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shape_c_on_conflict_do_update_and_multi_row_writes() {
    let server = TestServer::start().await;
    setup_range_table(&server, "cc", "cc_range", true).await;
    exec(
        &server,
        "INSERT INTO cc (id, grp, lo, hi) VALUES ('a', 1, 1, 10), ('b', 1, 1, 20)",
    )
    .await;

    // Shape C: INSERT values satisfy CHECK, merged DO UPDATE post-image (lo=99, hi=10) violates.
    assert_chk(
        &server,
        "INSERT INTO cc (id, grp, lo, hi) VALUES ('a', 1, 1, 10) \
         ON CONFLICT (id) DO UPDATE SET lo = 99",
        "cc_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cc", "a").await, ["1\t1\t10"]);

    // Valid EXCLUDED expression: lo = 25 - 20 = 5 against stored hi = 10.
    exec(
        &server,
        "INSERT INTO cc (id, grp, lo, hi) VALUES ('a', 1, 1, 25) \
         ON CONFLICT (id) DO UPDATE SET lo = EXCLUDED.hi - 20",
    )
    .await;
    assert_eq!(row_glh(&server, "cc", "a").await, ["1\t5\t10"]);

    // Multi-row ON CONFLICT DO UPDATE: conforming 'b' and 'c' precede violating 'a'.
    assert_chk(
        &server,
        "INSERT INTO cc (id, grp, lo, hi) \
         VALUES ('b', 1, 1, 20), ('c', 1, 2, 10), ('a', 1, 1, 10) \
         ON CONFLICT (id) DO UPDATE SET lo = EXCLUDED.lo + 15",
        "cc_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cc", "a").await, ["1\t5\t10"]);
    assert_eq!(row_glh(&server, "cc", "b").await, ["1\t1\t20"]);
    assert!(row_glh(&server, "cc", "c").await.is_empty());

    // Multi-row plain INSERT and UPSERT also reject atomically on CHECK failure.
    assert_chk(
        &server,
        "INSERT INTO cc (id, grp, lo, hi) VALUES ('d', 1, 2, 5), ('e', 1, 9, 3)",
        "cc_range",
    )
    .await;
    assert!(row_glh(&server, "cc", "d").await.is_empty());
    assert!(row_glh(&server, "cc", "e").await.is_empty());

    assert_chk(
        &server,
        "UPSERT INTO cc (id, grp, lo, hi) VALUES ('a', 1, 2, 10), ('b', 1, 25, 20)",
        "cc_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cc", "a").await, ["1\t5\t10"]);
    assert_eq!(row_glh(&server, "cc", "b").await, ["1\t1\t20"]);

    // INSERT ... SELECT rejects atomically when any projected row violates CHECK.
    exec(
        &server,
        "CREATE COLLECTION cc_src \
         (id TEXT PRIMARY KEY, grp INT, lo INT, hi INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO cc_src (id, grp, lo, hi) VALUES ('s1', 1, 3, 5), ('s2', 1, 9, 4)",
    )
    .await;
    assert_chk(
        &server,
        "INSERT INTO cc (id, grp, lo, hi) SELECT id, grp, lo, hi FROM cc_src",
        "cc_range",
    )
    .await;
    assert!(row_glh(&server, "cc", "s1").await.is_empty());
    assert!(row_glh(&server, "cc", "s2").await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_from_and_merge_enforce_check_on_post_image() {
    let server = TestServer::start().await;
    setup_range_table(&server, "cf_target", "cf_range", true).await;
    exec(
        &server,
        "CREATE COLLECTION cf_src \
         (id TEXT PRIMARY KEY, new_lo INT, new_hi INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO cf_target (id, grp, lo, hi) VALUES ('a', 1, 10, 20), ('b', 1, 5, 30)",
    )
    .await;
    exec(
        &server,
        "INSERT INTO cf_src (id, new_lo, new_hi) \
         VALUES ('a', 12, 12), ('b', 50, 40), ('c', 10, 5)",
    )
    .await;

    // UPDATE ... FROM: 'a' becomes (12, 20) valid, 'b' becomes (50, 30) invalid.
    assert_chk(
        &server,
        "UPDATE cf_target SET lo = cf_src.new_lo FROM cf_src WHERE cf_target.id = cf_src.id",
        "cf_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cf_target", "a").await, ["1\t10\t20"]);
    assert_eq!(row_glh(&server, "cf_target", "b").await, ["1\t5\t30"]);

    // Conforming UPDATE ... FROM succeeds.
    exec(
        &server,
        "UPDATE cf_target SET hi = cf_src.new_hi FROM cf_src WHERE cf_target.id = cf_src.id",
    )
    .await;
    assert_eq!(row_glh(&server, "cf_target", "a").await, ["1\t10\t12"]);
    assert_eq!(row_glh(&server, "cf_target", "b").await, ["1\t5\t40"]);

    // MERGE WHEN MATCHED THEN UPDATE violating CHECK rejects atomically.
    assert_chk(
        &server,
        "MERGE INTO cf_target t USING cf_src s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET lo = s.new_lo",
        "cf_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cf_target", "a").await, ["1\t10\t12"]);
    assert_eq!(row_glh(&server, "cf_target", "b").await, ["1\t5\t40"]);

    // MERGE WHEN NOT MATCHED THEN INSERT violating CHECK rejects atomically
    // even alongside valid WHEN MATCHED updates.
    assert_chk(
        &server,
        "MERGE INTO cf_target t USING cf_src s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET lo = 1 \
         WHEN NOT MATCHED THEN INSERT (id, grp, lo, hi) VALUES (s.id, 1, s.new_lo, s.new_hi)",
        "cf_range",
    )
    .await;
    assert_eq!(row_glh(&server, "cf_target", "a").await, ["1\t10\t12"]);
    assert_eq!(row_glh(&server, "cf_target", "b").await, ["1\t5\t40"]);
    assert!(row_glh(&server, "cf_target", "c").await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_semantics_eval_error_and_explicit_transaction() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION cn \
         (id TEXT PRIMARY KEY, lo INT, hi INT, den INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION cn ADD CONSTRAINT cn_range CHECK (NEW.lo <= NEW.hi)",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION cn ADD CONSTRAINT cn_div CHECK (NEW.lo / NEW.den > 0)",
    )
    .await;

    // PostgreSQL CHECK passes UNKNOWN (NULL): lo <= NULL and NULL <= hi pass.
    exec(
        &server,
        "INSERT INTO cn (id, lo, hi, den) VALUES ('n1', 10, NULL, 2), ('n2', NULL, 5, 2)",
    )
    .await;
    exec(
        &server,
        "INSERT INTO cn (id, lo, hi, den) VALUES ('n3', 10, 20, 2)",
    )
    .await;
    exec(&server, "UPDATE cn SET hi = NULL WHERE id = 'n3'").await;

    // Division by zero inside CHECK expression surfaces SQLSTATE 22012, not 23514.
    assert_pg_err(
        &server,
        "UPDATE cn SET den = 0 WHERE id = 'n1'",
        DIV_ZERO_ERR,
        "",
    )
    .await;
    let den = server
        .query_text("SELECT den FROM cn WHERE id = 'n1'")
        .await
        .unwrap();
    assert_eq!(den, ["2"]);

    // Explicit IS NOT NULL CHECK rejects NULL with 23514, including inside BEGIN..COMMIT.
    setup_range_table(&server, "cnn", "cnn_range", true).await;
    exec(
        &server,
        "ALTER COLLECTION cnn ADD CONSTRAINT cnn_lo_nn CHECK (NEW.lo IS NOT NULL)",
    )
    .await;
    exec(
        &server,
        "INSERT INTO cnn (id, grp, lo, hi) VALUES ('k1', 1, 1, 10)",
    )
    .await;
    assert_chk(
        &server,
        "UPDATE cnn SET lo = NULL WHERE id = 'k1'",
        "cnn_lo_nn",
    )
    .await;
    assert_eq!(row_glh(&server, "cnn", "k1").await, ["1\t1\t10"]);

    exec(&server, "BEGIN").await;
    exec(
        &server,
        "INSERT INTO cnn (id, grp, lo, hi) VALUES ('tx1', 1, 5, 10)",
    )
    .await;
    let upd = server
        .client
        .simple_query("UPDATE cnn SET lo = 99 WHERE id = 'tx1'")
        .await;
    let err = match upd {
        Err(e) => {
            let _ = server.exec("ROLLBACK").await;
            e
        }
        Ok(_) => server
            .client
            .simple_query("COMMIT")
            .await
            .expect_err("violating explicit txn must fail on UPDATE or COMMIT"),
    };
    assert_eq!(
        err.as_db_error().expect("DbError expected").code().code(),
        CHECK_ERR
    );
    assert!(row_glh(&server, "cnn", "tx1").await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_transports_enforce_shapes_a_b_c() {
    let server = TestServer::start().await;
    setup_range_table(&server, "ct", "ct_range", true).await;
    exec(
        &server,
        "INSERT INTO ct (id, grp, lo, hi) VALUES ('a', 1, 10, 20)",
    )
    .await;

    let shapes = [
        "UPDATE ct SET hi = 0 WHERE grp = 1",
        "UPDATE ct SET hi = hi - 100 WHERE id = 'a'",
        "INSERT INTO ct (id, grp, lo, hi) VALUES ('a', 1, 1, 10) \
         ON CONFLICT (id) DO UPDATE SET lo = 99",
    ];

    for sql in shapes {
        assert_chk(&server, sql, "ct_range").await;

        let (status, body) = server.http_query(sql).await;
        assert_eq!(status, 409, "HTTP {sql}: {status} {body}");
        assert!(body.contains("ct_range"), "HTTP body: {body}");

        let (nd_status, nd_body) = ndjson_query(&server, sql).await;
        assert!(
            nd_status == 200 || nd_status == 409,
            "NDJSON {sql}: {nd_status} {nd_body}"
        );
        assert!(nd_body.contains("\"error\""), "NDJSON body: {nd_body}");
        assert!(nd_body.contains("ct_range"), "NDJSON body: {nd_body}");

        let frame = ws_query(&server, sql).await;
        let ws_err = frame
            .get("error")
            .unwrap_or_else(|| panic!("WS expected error for {sql}: {frame}"));
        assert!(ws_err.to_string().contains("ct_range"), "WS: {frame}");

        let nat = native_query(&server, sql).await;
        let nat_err = nat
            .error
            .as_ref()
            .unwrap_or_else(|| panic!("Native error for {sql}"));
        assert_eq!(nat_err.code, CHECK_ERR, "Native: {}", nat_err.message);
        assert!(
            nat_err.message.contains("ct_range"),
            "Native: {}",
            nat_err.message
        );
    }
    assert_eq!(row_glh(&server, "ct", "a").await, ["1\t10\t20"]);

    server
        .http_exec(
            "INSERT INTO ct (id, grp, lo, hi) VALUES ('a', 1, 1, 10) \
             ON CONFLICT (id) DO UPDATE SET lo = 5",
        )
        .await;
    assert_eq!(row_glh(&server, "ct", "a").await, ["1\t5\t20"]);

    let ok_native = native_query(&server, "UPDATE ct SET hi = hi + 10 WHERE id = 'a'").await;
    assert!(ok_native.error.is_none(), "{:?}", ok_native.error);
    assert_eq!(row_glh(&server, "ct", "a").await, ["1\t5\t30"]);
}
