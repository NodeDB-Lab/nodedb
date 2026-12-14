// SPDX-License-Identifier: BUSL-1.1

//! `READ ONLY` transactions across pgwire (simple + extended),
//! Native (SQL + direct ops), and stateless HTTP / NDJSON / WebSocket requests
//! with SQLSTATE `25006`.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb_test_support::native_harness::{open_trust_session, send_request, send_sql};
use nodedb_types::protocol::{NativeResponse, OpCode, TextFields};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;
use tokio_tungstenite::tungstenite::Message;

use crate::harness::TestServer;

const ABORTED_SQLSTATE: &str = "25P02";
const READ_ONLY_SQLSTATE: &str = "25006";

struct NativeClient {
    stream: TcpStream,
    seq: u64,
}

impl NativeClient {
    async fn connect(server: &TestServer) -> Self {
        Self {
            stream: open_trust_session(server.native_port, "nodedb").await,
            seq: 1,
        }
    }

    async fn sql(&mut self, sql: &str) -> NativeResponse {
        self.seq += 1;
        send_sql(&mut self.stream, self.seq, sql).await
    }

    async fn request(&mut self, op: OpCode, fields: TextFields) -> NativeResponse {
        self.seq += 1;
        send_request(&mut self.stream, self.seq, op, fields).await
    }
}

fn assert_pg_sqlstate(err: &tokio_postgres::Error, expected_code: &str, ctx: &str) {
    let db_err = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{ctx}: expected DB error, got {err}"));
    assert_eq!(
        db_err.code().code(),
        expected_code,
        "{ctx}: wrong SQLSTATE (message: {})",
        db_err.message()
    );
    if expected_code == READ_ONLY_SQLSTATE {
        assert!(
            db_err.message().contains("read-only transaction"),
            "{ctx}: expected read-only transaction detail, got: {}",
            db_err.message()
        );
    }
}

async fn pg_show_setting(client: &tokio_postgres::Client, name: &str) -> String {
    let msgs = client
        .simple_query(&format!("SHOW {name}"))
        .await
        .unwrap_or_else(|e| panic!("SHOW {name}: {e}"));
    msgs.into_iter()
        .find_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .unwrap_or_else(|| panic!("SHOW {name} returned no row"))
}

async fn assert_pg_rows(server: &TestServer, sql: &str, expected: &[&str]) {
    assert_eq!(server.query_text(sql).await.expect(sql), expected);
}

async fn send_ndjson(server: &TestServer, sql: &str) -> (u16, String) {
    let url = format!("http://127.0.0.1:{}/v1/query/stream", server.http_port);
    let resp = reqwest::Client::new()
        .post(url)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .unwrap_or_else(|e| panic!("POST /v1/query/stream: {e}"));
    (
        resp.status().as_u16(),
        resp.text().await.unwrap_or_default(),
    )
}

async fn send_ws(server: &TestServer, sql: &str) -> Value {
    let url = format!("ws://127.0.0.1:{}/v1/ws", server.http_port);
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.expect("ws");
    let frame = serde_json::json!({ "id": 1, "method": "query", "params": { "sql": sql } });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send ws");
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(30), ws.next())
            .await
            .expect("ws timeout")
            .expect("ws open")
            .expect("ws msg");
        if let Message::Text(text) = msg {
            let parsed: Value = serde_json::from_str(&text).expect("ws json");
            if parsed["id"] == 1 {
                return parsed;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_begin_read_only_refuses_writes_with_25006_and_recovers_after_end() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ro_t (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')")
        .await
        .expect("create ro_t");
    server
        .exec("INSERT INTO ro_t (id, n) VALUES ('seed', 1)")
        .await
        .expect("seed ro_t");
    server
        .exec("CREATE COLLECTION ro_docs")
        .await
        .expect("create ro_docs");
    server
        .exec("CREATE SEQUENCE ro_seq START 1")
        .await
        .expect("create sequence");

    let refused_writes = [
        ("INSERT", "INSERT INTO ro_t (id, n) VALUES ('bad', 2)"),
        ("UPDATE", "UPDATE ro_t SET n = 99 WHERE id = 'seed'"),
        ("DELETE", "DELETE FROM ro_t WHERE id = 'seed'"),
        (
            "CREATE TABLE",
            "CREATE TABLE ro_bad (id TEXT PRIMARY KEY, n INT)",
        ),
        ("DROP TABLE", "DROP TABLE ro_t"),
        ("ALTER TABLE", "ALTER TABLE ro_t ADD COLUMN extra INT"),
        ("CREATE INDEX", "CREATE INDEX idx_ro_t_n ON ro_t (n)"),
        ("TRUNCATE", "TRUNCATE TABLE ro_t"),
        ("nextval", "SELECT nextval('ro_seq')"),
        (
            "INSERT object literal",
            "INSERT INTO ro_docs { \"id\": \"obj1\", \"n\": 1 }",
        ),
        (
            "GRAPH INSERT EDGE",
            "GRAPH INSERT EDGE IN 'ro_docs' FROM 'a' TO 'b' TYPE 'knows'",
        ),
    ];

    for (idx, (label, write_sql)) in refused_writes.iter().enumerate() {
        let begin_sql = if idx % 2 == 0 {
            "BEGIN READ ONLY"
        } else {
            "START TRANSACTION READ ONLY"
        };
        server.client.simple_query(begin_sql).await.expect("begin");
        assert_eq!(
            pg_show_setting(&server.client, "transaction_read_only").await,
            "on"
        );

        assert_pg_rows(&server, "SELECT n FROM ro_t WHERE id = 'seed'", &["1"]).await;
        server
            .client
            .simple_query("EXPLAIN SELECT n FROM ro_t WHERE id = 'seed'")
            .await
            .expect("EXPLAIN in READ ONLY txn must succeed");

        let err = server
            .client
            .simple_query(write_sql)
            .await
            .expect_err(&format!("{label} must fail in READ ONLY txn"));
        assert_pg_sqlstate(&err, READ_ONLY_SQLSTATE, label);

        // Failed statement aborts the block until ROLLBACK/COMMIT.
        let aborted = server
            .client
            .simple_query("SELECT 1")
            .await
            .expect_err("aborted block must refuse subsequent query");
        assert_pg_sqlstate(&aborted, ABORTED_SQLSTATE, label);

        let end_sql = if idx % 2 == 0 { "ROLLBACK" } else { "COMMIT" };
        server.client.simple_query(end_sql).await.expect(end_sql);
        assert_eq!(
            pg_show_setting(&server.client, "transaction_read_only").await,
            "off"
        );
    }

    assert_pg_rows(
        &server,
        "SELECT id || ':' || CAST(n AS TEXT) FROM ro_t",
        &["seed:1"],
    )
    .await;
    assert_pg_rows(&server, "SELECT id FROM ro_docs", &[]).await;
    assert_pg_rows(&server, "SELECT nextval('ro_seq')", &["1"]).await;

    server
        .client
        .simple_query("INSERT INTO ro_t (id, n) VALUES ('after', 42)")
        .await
        .expect("autocommit INSERT after READ ONLY rollback must succeed");
    assert_pg_rows(&server, "SELECT n FROM ro_t WHERE id = 'after'", &["42"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_extended_query_refuses_write_in_read_only_txn() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ro_ext (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        )
        .await
        .expect("create ro_ext");

    let stmt = server
        .client
        .prepare("INSERT INTO ro_ext (id, n) VALUES ($1, $2)")
        .await
        .expect("prepare INSERT");

    server
        .client
        .simple_query("BEGIN READ ONLY")
        .await
        .expect("begin read only");
    let err = server
        .client
        .execute(&stmt, &[&"k1", &7i32])
        .await
        .expect_err("extended INSERT in READ ONLY txn must fail");
    assert_pg_sqlstate(&err, READ_ONLY_SQLSTATE, "extended INSERT");

    server
        .client
        .simple_query("ROLLBACK")
        .await
        .expect("rollback");
    assert_pg_rows(&server, "SELECT id FROM ro_ext", &[]).await;

    server
        .client
        .execute(&stmt, &[&"k1", &7i32])
        .await
        .expect("extended INSERT after ROLLBACK must succeed");
    assert_pg_rows(&server, "SELECT n FROM ro_ext WHERE id = 'k1'", &["7"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_set_transaction_and_session_characteristics_read_only() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ro_mode (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        )
        .await
        .expect("create ro_mode");

    // SET TRANSACTION READ ONLY after plain BEGIN.
    server.client.simple_query("BEGIN").await.expect("begin");
    server
        .client
        .simple_query("SET TRANSACTION READ ONLY")
        .await
        .expect("set transaction read only");
    let err = server
        .client
        .simple_query("INSERT INTO ro_mode (id, n) VALUES ('a', 1)")
        .await
        .expect_err("INSERT after SET TRANSACTION READ ONLY must fail");
    assert_pg_sqlstate(&err, READ_ONLY_SQLSTATE, "SET TRANSACTION READ ONLY");
    server
        .client
        .simple_query("ROLLBACK")
        .await
        .expect("rollback");

    // SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY persists across transactions
    // unless overridden by BEGIN READ WRITE or reset via SET SESSION CHARACTERISTICS ... READ WRITE.
    server
        .client
        .simple_query("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        .await
        .expect("set session read only");

    let err = server
        .client
        .simple_query("INSERT INTO ro_mode (id, n) VALUES ('b', 2)")
        .await
        .expect_err("autocommit INSERT under session READ ONLY must fail");
    assert_pg_sqlstate(&err, READ_ONLY_SQLSTATE, "session default read only");

    server
        .client
        .simple_query("BEGIN")
        .await
        .expect("begin inheriting default");
    let err = server
        .client
        .simple_query("INSERT INTO ro_mode (id, n) VALUES ('c', 3)")
        .await
        .expect_err("BEGIN inheriting session READ ONLY must refuse INSERT");
    assert_pg_sqlstate(&err, READ_ONLY_SQLSTATE, "inherited BEGIN read only");
    server
        .client
        .simple_query("ROLLBACK")
        .await
        .expect("rollback");

    server
        .client
        .simple_query("BEGIN READ WRITE")
        .await
        .expect("begin read write override");
    server
        .client
        .simple_query("INSERT INTO ro_mode (id, n) VALUES ('rw', 10)")
        .await
        .expect("INSERT in BEGIN READ WRITE must succeed");
    server.client.simple_query("COMMIT").await.expect("commit");

    server
        .client
        .simple_query("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE")
        .await
        .expect("reset session read write");
    server
        .client
        .simple_query("INSERT INTO ro_mode (id, n) VALUES ('end', 11)")
        .await
        .expect("INSERT after resetting session default must succeed");

    assert_eq!(
        server
            .query_text("SELECT id FROM ro_mode ORDER BY id")
            .await
            .expect("verify ro_mode"),
        ["end", "rw"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_read_only_txn_refuses_sql_and_direct_writes_with_25006() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ro_nat (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        )
        .await
        .expect("create ro_nat");
    server
        .exec("CREATE COLLECTION ro_nat_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create ro_nat_kv");
    server
        .exec("INSERT INTO ro_nat (id, n) VALUES ('seed', 5)")
        .await
        .expect("seed ro_nat");

    let mut client = NativeClient::connect(&server).await;
    assert!(client.sql("BEGIN READ ONLY").await.error.is_none());
    assert!(
        client
            .sql("SELECT n FROM ro_nat WHERE id = 'seed'")
            .await
            .error
            .is_none()
    );

    let err = client
        .sql("INSERT INTO ro_nat (id, n) VALUES ('bad', 1)")
        .await
        .error
        .expect("INSERT in Native BEGIN READ ONLY must fail");
    assert_eq!(err.code, READ_ONLY_SQLSTATE, "{}", err.message);

    let aborted = client
        .sql("SELECT 1")
        .await
        .error
        .expect("aborted native block must refuse query");
    assert_eq!(aborted.code, ABORTED_SQLSTATE, "{}", aborted.message);
    assert!(client.sql("ROLLBACK").await.error.is_none());

    // Direct OpCode::PointPut after SET TRANSACTION READ ONLY must also fail with 25006.
    assert!(client.sql("BEGIN").await.error.is_none());
    assert!(
        client
            .sql("SET TRANSACTION READ ONLY")
            .await
            .error
            .is_none()
    );
    let put_err = client
        .request(
            OpCode::PointPut,
            TextFields {
                collection: Some("ro_nat_kv".to_owned()),
                document_id: Some("bad_k".to_owned()),
                data: Some(br#"{"v": 1}"#.to_vec()),
                ..Default::default()
            },
        )
        .await
        .error
        .expect("PointPut in READ ONLY txn must fail");
    assert_eq!(put_err.code, READ_ONLY_SQLSTATE, "{}", put_err.message);
    assert!(client.sql("ROLLBACK").await.error.is_none());

    // Normal writes succeed after ROLLBACK.
    assert!(
        client
            .sql("INSERT INTO ro_nat (id, n) VALUES ('ok', 9)")
            .await
            .error
            .is_none()
    );
    assert_eq!(
        server
            .query_text("SELECT id FROM ro_nat ORDER BY id")
            .await
            .expect("verify ro_nat"),
        ["ok", "seed"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stateless_http_ndjson_ws_read_only_transactions() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ro_http (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        )
        .await
        .expect("create ro_http");
    server
        .exec("INSERT INTO ro_http (id, n) VALUES ('seed', 1)")
        .await
        .expect("seed ro_http");

    // Read-only stateless query succeeds on HTTP, NDJSON, and WS.
    let (status, body) = server
        .http_query("BEGIN READ ONLY; SELECT n FROM ro_http WHERE id = 'seed'; COMMIT")
        .await;
    assert_eq!(status, 200, "HTTP read-only SELECT: {body}");

    let (nd_status, nd_body) = send_ndjson(
        &server,
        "BEGIN READ ONLY; SELECT n FROM ro_http WHERE id = 'seed'; COMMIT",
    )
    .await;
    assert_eq!(nd_status, 200, "NDJSON read-only SELECT: {nd_body}");

    let ws_ok = send_ws(
        &server,
        "BEGIN READ ONLY; SELECT n FROM ro_http WHERE id = 'seed'; COMMIT",
    )
    .await;
    assert!(ws_ok.get("error").is_none(), "WS read-only SELECT: {ws_ok}");

    // Write inside stateless BEGIN READ ONLY ... COMMIT is refused with 25006 and stores nothing.
    let (bad_status, bad_body) = server
        .http_query("BEGIN READ ONLY; INSERT INTO ro_http (id, n) VALUES ('bad_h', 9); COMMIT")
        .await;
    assert_ne!(
        bad_status, 200,
        "HTTP READ ONLY write must fail: {bad_body}"
    );
    assert!(
        bad_body.contains(READ_ONLY_SQLSTATE) || bad_body.contains("read-only transaction"),
        "HTTP error must carry 25006 / read-only detail: {bad_body}"
    );

    let (_, nd_bad) = send_ndjson(
        &server,
        "START TRANSACTION READ ONLY; CREATE TABLE ro_http_bad (id TEXT PRIMARY KEY, n INT); COMMIT",
    )
    .await;
    assert!(
        nd_bad.contains(READ_ONLY_SQLSTATE) || nd_bad.contains("read-only transaction"),
        "NDJSON error must carry 25006 / read-only detail: {nd_bad}"
    );

    let ws_bad = send_ws(
        &server,
        "BEGIN READ ONLY; UPDATE ro_http SET n = 99 WHERE id = 'seed'; COMMIT",
    )
    .await;
    assert!(
        ws_bad.get("error").is_some(),
        "WS write in READ ONLY must error: {ws_bad}"
    );
    assert!(
        ws_bad.to_string().contains(READ_ONLY_SQLSTATE)
            || ws_bad.to_string().contains("read-only transaction"),
        "WS error must carry 25006 / read-only detail: {ws_bad}"
    );

    // Normal autocommit write still succeeds afterwards and no bad row leaked.
    let (ok_status, ok_body) = server
        .http_query("INSERT INTO ro_http (id, n) VALUES ('ok', 2)")
        .await;
    assert_eq!(
        ok_status, 200,
        "HTTP autocommit write after error: {ok_body}"
    );
    assert_eq!(
        server
            .query_text("SELECT id || ':' || CAST(n AS TEXT) FROM ro_http ORDER BY id")
            .await
            .expect("verify ro_http"),
        ["ok:2", "seed:1"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_read_only_refuses_rate_check_and_audited_weighted_pick() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ro_wp (key TEXT PRIMARY KEY, w FLOAT) WITH (engine='kv')")
        .await
        .expect("create ro_wp");
    server
        .exec("INSERT INTO ro_wp (key, w) VALUES ('a', 1.0)")
        .await
        .expect("seed ro_wp");

    for rate_sql in [
        "SELECT RATE_CHECK('ro_gate', 'k1', 5, 60)",
        "SELECT RATE_CHECK ('ro_gate', 'k1', 5, 60)",
    ] {
        server
            .client
            .simple_query("BEGIN READ ONLY")
            .await
            .expect("begin read only");
        let err = server
            .client
            .simple_query(rate_sql)
            .await
            .expect_err("RATE_CHECK in READ ONLY txn must fail");
        assert_pg_sqlstate(&err, READ_ONLY_SQLSTATE, rate_sql);
        server
            .client
            .simple_query("ROLLBACK")
            .await
            .expect("rollback");
    }

    let remaining_rows = server
        .query_text("SELECT RATE_REMAINING('ro_gate', 'k1', 5, 60)")
        .await
        .expect("read RATE_REMAINING");
    let remaining: Value =
        serde_json::from_str(&remaining_rows[0]).expect("parse RATE_REMAINING json");
    assert_eq!(
        remaining["current"], 0,
        "refused RATE_CHECK must leave counter untouched: {remaining}"
    );

    // Non-audited WEIGHTED_PICK is read-only; AUDIT => TRUE must fail with 25006.
    server
        .client
        .simple_query("BEGIN READ ONLY")
        .await
        .expect("begin read only");
    server
        .client
        .simple_query("SELECT * FROM WEIGHTED_PICK('ro_wp', weight => 'w', count => 1)")
        .await
        .expect("non-audited WEIGHTED_PICK in READ ONLY txn must succeed");
    let wp_err = server
        .client
        .simple_query(
            "SELECT * FROM WEIGHTED_PICK('ro_wp', weight => 'w', count => 1, AUDIT => TRUE)",
        )
        .await
        .expect_err("audited WEIGHTED_PICK in READ ONLY txn must fail");
    assert_pg_sqlstate(&wp_err, READ_ONLY_SQLSTATE, "audited WEIGHTED_PICK");
    server
        .client
        .simple_query("ROLLBACK")
        .await
        .expect("rollback");
}
