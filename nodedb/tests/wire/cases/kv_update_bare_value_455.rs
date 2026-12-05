// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for GitHub issue #455:
//! - SQL `UPDATE` (keyed, predicate, expression RHS, transactions, `RETURNING`)
//!   on bare-value KV collections `(key ..., value ...)` keeps the raw-bytes
//!   body shape and preserves `TypeMismatch` on genuinely invalid field sets.
//! - Custom-named primary-key KV collections `(k TEXT PRIMARY KEY, v TEXT)`
//!   update via `SET v = ...` and report only `["k", "v"]` on `SELECT *` and
//!   `RETURNING *` without injecting a duplicate `key` column.
//! - Multi-column KV `UPDATE` supports both literal and expression RHS.

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;
use tokio_postgres::SimpleQueryMessage;

async fn exec_affected(server: &TestServer, sql: &str) -> u64 {
    let msgs = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e:?}"));
    msgs.iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no CommandComplete for {sql}"))
}

async fn columns_and_rows(server: &TestServer, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let msgs = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e:?}"));
    let mut cols = Vec::new();
    let mut rows = Vec::new();
    for msg in msgs {
        match msg {
            SimpleQueryMessage::RowDescription(desc) if cols.is_empty() => {
                cols = desc.iter().map(|c| c.name().to_string()).collect();
            }
            SimpleQueryMessage::Row(row) => {
                if cols.is_empty() {
                    cols = row.columns().iter().map(|c| c.name().to_string()).collect();
                }
                rows.push(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("").to_string())
                        .collect(),
                );
            }
            _ => {}
        }
    }
    (cols, rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_bare_value_text_keyed_predicate_txn_and_returning() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION u8_text (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO u8_text (key, value) VALUES ('a', 'one'), ('b', 'one'), ('c', '1')")
        .await
        .unwrap();

    // Keyed UPDATE on bare-value text, including absent-key no-op.
    assert_eq!(
        exec_affected(&server, "UPDATE u8_text SET value = 'two' WHERE key = 'a'").await,
        1
    );
    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u8_text SET value = 'nope' WHERE key = 'missing'"
        )
        .await,
        0
    );
    // Single-byte fixint '1' -> '2' must stay raw bytes.
    assert_eq!(
        exec_affected(&server, "UPDATE u8_text SET value = '2' WHERE key = 'c'").await,
        1
    );

    let mut resp = server.resp_session("u8_text_user", "u8_text").await;
    assert_eq!(
        resp.cmd(&["GET", "a"]).await,
        Reply::Bulk(Some("two".to_string()))
    );
    assert_eq!(
        resp.cmd(&["GET", "c"]).await,
        Reply::Bulk(Some("2".to_string()))
    );
    // RESP HSET on a bare-value key must still return WRONGTYPE.
    let hset_reply = resp.cmd(&["HSET", "a", "value", "hijack"]).await;
    assert!(
        matches!(hset_reply, Reply::Error(ref msg) if msg.starts_with("WRONGTYPE")),
        "expected WRONGTYPE from RESP HSET on bare value, got {hset_reply:?}"
    );

    // Predicate UPDATE matching only value = 'one'.
    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u8_text SET value = 'matched' WHERE value = 'one'"
        )
        .await,
        1
    );
    assert_eq!(
        server
            .query_rows("SELECT key, value FROM u8_text ORDER BY key")
            .await
            .unwrap(),
        vec![
            vec!["a".to_string(), "two".to_string()],
            vec!["b".to_string(), "matched".to_string()],
            vec!["c".to_string(), "2".to_string()],
        ]
    );

    // RETURNING * and named RETURNING on keyed and predicate UPDATE.
    let (ret_cols, ret_rows) = columns_and_rows(
        &server,
        "UPDATE u8_text SET value = 'returned' WHERE key = 'a' RETURNING key, value",
    )
    .await;
    assert_eq!(ret_cols, vec!["key", "value"]);
    assert_eq!(
        ret_rows,
        vec![vec!["a".to_string(), "returned".to_string()]]
    );

    let (pred_cols, mut pred_rows) = columns_and_rows(
        &server,
        "UPDATE u8_text SET value = value || '!' WHERE key != 'c' RETURNING *",
    )
    .await;
    pred_rows.sort();
    assert_eq!(pred_cols, vec!["key", "value"]);
    assert_eq!(
        pred_rows,
        vec![
            vec!["a".to_string(), "returned!".to_string()],
            vec!["b".to_string(), "matched!".to_string()],
        ]
    );

    // BEGIN..ROLLBACK leaves values untouched; BEGIN..COMMIT persists them.
    server.exec("BEGIN").await.unwrap();
    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u8_text SET value = 'rolled' WHERE key = 'a'"
        )
        .await,
        1
    );
    assert_eq!(
        server
            .query_text("SELECT value FROM u8_text WHERE key = 'a'")
            .await
            .unwrap(),
        vec!["rolled".to_string()]
    );
    server.exec("ROLLBACK").await.unwrap();
    assert_eq!(
        server
            .query_text("SELECT value FROM u8_text WHERE key = 'a'")
            .await
            .unwrap(),
        vec!["returned!".to_string()]
    );

    server.exec("BEGIN").await.unwrap();
    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u8_text SET value = 'committed' WHERE value = 'matched!'"
        )
        .await,
        1
    );
    assert_eq!(
        exec_affected(&server, "UPDATE u8_text SET value = 'fin' WHERE key = 'a'").await,
        1
    );
    server.exec("COMMIT").await.unwrap();

    assert_eq!(
        resp.cmd(&["GET", "a"]).await,
        Reply::Bulk(Some("fin".to_string()))
    );
    assert_eq!(
        resp.cmd(&["GET", "b"]).await,
        Reply::Bulk(Some("committed".to_string()))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_bare_value_int_literal_and_expr_updates() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION u8_int (key TEXT PRIMARY KEY, value INT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO u8_int (key, value) VALUES ('a', 1), ('b', 5)")
        .await
        .unwrap();

    assert_eq!(
        exec_affected(&server, "UPDATE u8_int SET value = 2 WHERE key = 'a'").await,
        1
    );
    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u8_int SET value = value + 10 WHERE key = 'a'"
        )
        .await,
        1
    );
    assert_eq!(
        exec_affected(&server, "UPDATE u8_int SET value = value + 10").await,
        2
    );

    assert_eq!(
        server
            .query_rows("SELECT key, value FROM u8_int ORDER BY key")
            .await
            .unwrap(),
        vec![
            vec!["a".to_string(), "22".to_string()],
            vec!["b".to_string(), "15".to_string()],
        ]
    );

    let mut resp = server.resp_session("u8_int_user", "u8_int").await;
    assert_eq!(
        resp.cmd(&["GET", "a"]).await,
        Reply::Bulk(Some("22".to_string()))
    );

    // Transaction with expression RHS.
    server.exec("BEGIN").await.unwrap();
    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u8_int SET value = value + 100 WHERE key = 'b'"
        )
        .await,
        1
    );
    assert_eq!(
        server
            .query_text("SELECT value FROM u8_int WHERE key = 'b'")
            .await
            .unwrap(),
        vec!["115".to_string()]
    );
    server.exec("COMMIT").await.unwrap();

    assert_eq!(
        server
            .query_text("SELECT value FROM u8_int WHERE key = 'b'")
            .await
            .unwrap(),
        vec!["115".to_string()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_bare_value_row_refuses_unrelated_typed_column_update() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION u8_mixed (key TEXT PRIMARY KEY, value TEXT, n INT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO u8_mixed (key, value) VALUES ('a', 'bare')")
        .await
        .unwrap();

    server
        .expect_error(
            "UPDATE u8_mixed SET n = 1 WHERE key = 'a'",
            "holds a bare value",
        )
        .await;
    assert_eq!(
        server
            .query_text("SELECT value FROM u8_mixed WHERE key = 'a'")
            .await
            .unwrap(),
        vec!["bare".to_string()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_custom_pk_update_and_star_columns_omit_extra_key() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION u10 (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO u10 (k, v) VALUES ('a', 'one')")
        .await
        .unwrap();

    let (cols, rows) = columns_and_rows(&server, "SELECT * FROM u10").await;
    assert_eq!(cols, vec!["k", "v"]);
    assert_eq!(rows, vec![vec!["a".to_string(), "one".to_string()]]);

    assert_eq!(
        exec_affected(&server, "UPDATE u10 SET v = 'two' WHERE k = 'a'").await,
        1
    );
    let (cols, rows) = columns_and_rows(&server, "SELECT * FROM u10 WHERE k = 'a'").await;
    assert_eq!(cols, vec!["k", "v"]);
    assert_eq!(rows, vec![vec!["a".to_string(), "two".to_string()]]);

    let (ret_cols, ret_rows) = columns_and_rows(
        &server,
        "UPDATE u10 SET v = v || '_three' WHERE k = 'a' RETURNING *",
    )
    .await;
    assert_eq!(ret_cols, vec!["k", "v"]);
    assert_eq!(
        ret_rows,
        vec![vec!["a".to_string(), "two_three".to_string()]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_multi_column_keyed_and_predicate_update() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION u9 (key TEXT PRIMARY KEY, a TEXT, b INT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO u9 (key, a, b) VALUES ('k1', 'x', 10), ('k2', 'y', 20)")
        .await
        .unwrap();

    assert_eq!(
        exec_affected(
            &server,
            "UPDATE u9 SET a = 'x2', b = b + 5 WHERE key = 'k1'"
        )
        .await,
        1
    );
    assert_eq!(
        exec_affected(&server, "UPDATE u9 SET a = 'big', b = b * 2 WHERE b >= 20").await,
        1
    );

    let (cols, rows) = columns_and_rows(&server, "SELECT key, a, b FROM u9 ORDER BY key").await;
    assert_eq!(cols, vec!["key", "a", "b"]);
    assert_eq!(
        rows,
        vec![
            vec!["k1".to_string(), "x2".to_string(), "15".to_string()],
            vec!["k2".to_string(), "big".to_string(), "40".to_string()],
        ]
    );
}
