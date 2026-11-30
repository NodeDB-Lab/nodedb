// SPDX-License-Identifier: BUSL-1.1

//! Named SQL queries (`SELECT k`, `WHERE`, `ORDER BY`, `GROUP BY`, `JOIN`,
//! `DELETE ... RETURNING k`) over rows written via RESP `SET` on a KV
//! collection with a declared primary-key column other than `key`.

use std::sync::Arc;

use nodedb::control::server::resp::listener::RespListener;
use nodedb_test_support::pgwire_harness::TestServer;

use crate::cases::support::resp_client::{Reply, session};

const PASSWORD: &str = "kv-named-pw-1";

async fn start_resp_listener(server: &TestServer) -> std::net::SocketAddr {
    let listener = RespListener::bind("127.0.0.1:0".parse().expect("loopback addr"))
        .await
        .expect("RESP bind");
    let addr = listener.addr();
    let shared = Arc::clone(&server.shared);
    let gate = Arc::clone(&shared.startup);
    let (bus, _rx) = nodedb::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
    tokio::spawn(async move {
        let _ = listener
            .run(
                shared,
                Arc::new(tokio::sync::Semaphore::new(32)),
                None,
                gate,
                bus,
            )
            .await;
    });
    addr
}

async fn query_columns_and_rows(server: &TestServer, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let msgs = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    for msg in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            if columns.is_empty() {
                columns = row.columns().iter().map(|c| c.name().to_string()).collect();
            }
            rows.push(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("").to_string())
                    .collect(),
            );
        }
    }
    (columns, rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_set_rows_support_named_kv_sql_and_keys() {
    let server = TestServer::start().await;
    server
        .exec("CREATE TABLE kv_named (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await
        .expect("create kv_named");
    server
        .exec("CREATE TABLE kv_join_ref (id TEXT PRIMARY KEY, tag TEXT)")
        .await
        .expect("create kv_join_ref");
    server
        .exec("INSERT INTO kv_join_ref (id, tag) VALUES ('foo', 'tagged')")
        .await
        .expect("seed kv_join_ref");
    server
        .exec(&format!("CREATE USER kv_resp_user PASSWORD '{PASSWORD}'"))
        .await
        .expect("create user");
    server
        .exec("GRANT ROLE readwrite TO kv_resp_user")
        .await
        .expect("grant readwrite");

    let addr = start_resp_listener(&server).await;
    let mut resp = session(addr, "kv_resp_user", PASSWORD, "kv_named").await;
    assert!(!resp.cmd(&["SET", "foo", "bar"]).await.is_error());
    assert!(!resp.cmd(&["SET", "f2", "val2"]).await.is_error());
    assert!(!resp.cmd(&["SET", "baz", "qux"]).await.is_error());

    // KEYS * continues to read the stored key field.
    let keys = resp.cmd(&["KEYS", "*"]).await;
    let Reply::Array(items) = keys else {
        panic!("KEYS * expected array reply, got {keys:?}");
    };
    let mut key_names: Vec<String> = items
        .into_iter()
        .map(|item| match item {
            Reply::Bulk(Some(k)) => k,
            other => panic!("unexpected KEYS * item: {other:?}"),
        })
        .collect();
    key_names.sort();
    assert_eq!(key_names, vec!["baz", "f2", "foo"]);

    // Point-get named PK, alias, expression, and SELECT * (no duplicate `key`).
    assert_eq!(
        server
            .query_rows("SELECT k FROM kv_named WHERE k = 'foo'")
            .await
            .expect("point SELECT k"),
        vec![vec!["foo".to_string()]]
    );
    let (alias_cols, alias_rows) = query_columns_and_rows(
        &server,
        "SELECT k AS alias, v FROM kv_named WHERE k = 'foo'",
    )
    .await;
    assert_eq!(alias_cols, vec!["alias", "v"]);
    assert_eq!(alias_rows, vec![vec!["foo".to_string(), "bar".to_string()]]);
    assert_eq!(
        server
            .query_rows("SELECT k || '_x' FROM kv_named WHERE k = 'foo'")
            .await
            .expect("point SELECT expr"),
        vec![vec!["foo_x".to_string()]]
    );
    let (point_star_cols, point_star_rows) =
        query_columns_and_rows(&server, "SELECT * FROM kv_named WHERE k = 'foo'").await;
    assert_eq!(point_star_cols, vec!["k", "v"]);
    assert_eq!(
        point_star_rows,
        vec![vec!["foo".to_string(), "bar".to_string()]]
    );

    // Full scan SELECT k and SELECT * return (k, v) without duplicate `key`.
    let mut scanned_k = server
        .query_rows("SELECT k FROM kv_named")
        .await
        .expect("SELECT k");
    scanned_k.sort();
    assert_eq!(
        scanned_k,
        vec![
            vec!["baz".to_string()],
            vec!["f2".to_string()],
            vec!["foo".to_string()],
        ]
    );
    let (star_cols, star_rows) =
        query_columns_and_rows(&server, "SELECT * FROM kv_named ORDER BY k").await;
    assert_eq!(star_cols, vec!["k", "v"]);
    assert_eq!(
        star_rows,
        vec![
            vec!["baz".to_string(), "qux".to_string()],
            vec!["f2".to_string(), "val2".to_string()],
            vec!["foo".to_string(), "bar".to_string()],
        ]
    );

    // Filter + ORDER BY on declared PK.
    assert_eq!(
        server
            .query_rows("SELECT k FROM kv_named WHERE k LIKE 'f%' ORDER BY k")
            .await
            .expect("WHERE LIKE ORDER BY"),
        vec![vec!["f2".to_string()], vec!["foo".to_string()]]
    );

    // GROUP BY on declared PK.
    assert_eq!(
        server
            .query_rows("SELECT k, COUNT(*) FROM kv_named GROUP BY k ORDER BY k")
            .await
            .expect("GROUP BY k"),
        vec![
            vec!["baz".to_string(), "1".to_string()],
            vec!["f2".to_string(), "1".to_string()],
            vec!["foo".to_string(), "1".to_string()],
        ]
    );

    // JOIN on declared PK, both explicit projection and SELECT * (no duplicate k/key).
    assert_eq!(
        server
            .query_rows("SELECT a.k, a.v, b.tag FROM kv_named a JOIN kv_join_ref b ON a.k = b.id")
            .await
            .expect("JOIN ON a.k"),
        vec![vec![
            "foo".to_string(),
            "bar".to_string(),
            "tagged".to_string(),
        ]]
    );
    let (join_cols, join_rows) = query_columns_and_rows(
        &server,
        "SELECT * FROM kv_named a JOIN kv_join_ref b ON a.k = b.id",
    )
    .await;
    assert_eq!(join_cols, vec!["k", "v", "id", "tag"]);
    assert_eq!(
        join_rows,
        vec![vec![
            "foo".to_string(),
            "bar".to_string(),
            "foo".to_string(),
            "tagged".to_string(),
        ]]
    );

    // DELETE ... WHERE k = 'foo' RETURNING k (point delete) and predicate delete.
    assert_eq!(
        server
            .query_rows("DELETE FROM kv_named WHERE k = 'foo' RETURNING k")
            .await
            .expect("DELETE point RETURNING k"),
        vec![vec!["foo".to_string()]]
    );
    assert_eq!(
        server
            .query_rows("DELETE FROM kv_named WHERE k LIKE 'f%' RETURNING k")
            .await
            .expect("DELETE predicate RETURNING k"),
        vec![vec!["f2".to_string()]]
    );

    // RESP KEYS * still sees the surviving key.
    assert_eq!(
        resp.cmd(&["KEYS", "*"]).await,
        Reply::Array(vec![Reply::Bulk(Some("baz".into()))])
    );

    server.graceful_shutdown().await;
}
