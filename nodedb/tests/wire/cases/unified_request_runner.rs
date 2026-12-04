// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire conformance for the unified sequential multi-statement runner
//! across HTTP `/v1/query`, HTTP `/v1/query/stream`, WebSocket `/v1/ws`, Native,
//! and pgwire simple query.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb_test_support::native_harness::{open_trust_session, send_sql};
use nodedb_types::Value as NdbValue;
use nodedb_types::protocol::NativeResponse;
use serde_json::Value;
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;
use tokio_tungstenite::tungstenite::Message;

use crate::harness::TestServer;

#[derive(Clone, Copy, Debug)]
enum Transport {
    Http,
    Ndjson,
    Ws,
    Native,
    Pgwire,
}

impl Transport {
    const ALL: [Self; 5] = [
        Self::Http,
        Self::Ndjson,
        Self::Ws,
        Self::Native,
        Self::Pgwire,
    ];
    const STATELESS: [Self; 3] = [Self::Http, Self::Ndjson, Self::Ws];

    fn tag(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Ndjson => "ndjson",
            Self::Ws => "ws",
            Self::Native => "native",
            Self::Pgwire => "pgwire",
        }
    }
}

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
    let (mut ws, _) = tokio_tungstenite::connect_async(url)
        .await
        .expect("connect ws");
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

fn parse_ndjson(body: &str) -> Vec<Value> {
    body.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("bad ndjson {l}: {e}")))
        .collect()
}

async fn run_on(server: &TestServer, transport: Transport, sql: &str) -> Result<String, String> {
    match transport {
        Transport::Http => {
            let (status, body) = server.http_query(sql).await;
            if (200..300).contains(&status) {
                Ok(body)
            } else {
                Err(format!("status={status} body={body}"))
            }
        }
        Transport::Ndjson => {
            let (status, body) = send_ndjson(server, sql).await;
            if !(200..300).contains(&status) {
                return Err(format!("status={status} body={body}"));
            }
            if let Some(err) = parse_ndjson(&body)
                .into_iter()
                .find(|v| v.get("error").is_some())
            {
                return Err(err.to_string());
            }
            Ok(body)
        }
        Transport::Ws => {
            let frame = send_ws(server, sql).await;
            frame
                .get("error")
                .map_or_else(|| Ok(frame["result"].to_string()), |e| Err(e.to_string()))
        }
        Transport::Native => {
            let resp = NativeClient::connect(server).await.sql(sql).await;
            resp.error.map_or_else(
                || Ok(format!("{:?}", resp.rows)),
                |e| Err(format!("{} {}", e.code, e.message)),
            )
        }
        Transport::Pgwire => match server.client.simple_query(sql).await {
            Ok(msgs) => Ok(msgs
                .into_iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or("").to_owned()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n")),
            Err(e) => Err(format!("{e:?} {:?}", e.as_db_error())),
        },
    }
}

async fn assert_absent(server: &TestServer, coll: &str, id: &str) {
    let rows = server
        .query_text(&format!("SELECT id FROM {coll} WHERE id = '{id}'"))
        .await
        .expect("query_text");
    assert!(rows.is_empty(), "{coll}.{id} must be absent, got {rows:?}");
}

async fn assert_col_eq(server: &TestServer, coll: &str, col: &str, id: &str, expected: &str) {
    let rows = server
        .query_text(&format!("SELECT {col} FROM {coll} WHERE id = '{id}'"))
        .await
        .unwrap();
    assert_eq!(rows, [expected], "{coll}.{id}.{col}");
}

async fn setup_strict(server: &TestServer, coll: &str) {
    let ddl = format!(
        "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')"
    );
    server.exec(&ddl).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_five_transports_multi_statement_read_after_write() {
    let server = TestServer::start().await;
    setup_strict(&server, "urr_ryow").await;

    for t in Transport::ALL {
        let id = format!("k_{}", t.tag());
        let sql = format!(
            "INSERT INTO urr_ryow (id, n) VALUES ('{id}', 10); \
             UPDATE urr_ryow SET n = 42 WHERE id = '{id}'; \
             SELECT n FROM urr_ryow WHERE id = '{id}'"
        );
        let out = run_on(&server, t, &sql)
            .await
            .unwrap_or_else(|e| panic!("{t:?} RYOW: {e}"));
        assert!(out.contains("42"), "{t:?} missing 42: {out}");
        assert_col_eq(&server, "urr_ryow", "n", &id, "42").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_and_ndjson_graph_and_match_single_and_multi_statement() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION urr_graph").await.unwrap();

    let ws_ins = send_ws(
        &server,
        "GRAPH INSERT EDGE IN 'urr_graph' FROM 'ws_a' TO 'ws_b' TYPE 'knows'",
    )
    .await;
    assert!(ws_ins.get("error").is_none(), "ws graph insert: {ws_ins}");
    let ws_match = send_ws(&server, "MATCH (x)-[:knows]->(y) RETURN x, y").await;
    assert!(ws_match.get("error").is_none(), "ws match: {ws_match}");
    let ws_txt = ws_match["result"].to_string();
    assert!(
        ws_txt.contains("ws_a") && ws_txt.contains("ws_b"),
        "{ws_match}"
    );

    let (nd_status, nd_body) = send_ndjson(
        &server,
        "GRAPH INSERT EDGE IN 'urr_graph' FROM 'nd_a' TO 'nd_b' TYPE 'links'; MATCH (x)-[:links]->(y) RETURN x, y",
    ).await;
    assert_eq!(nd_status, 200, "ndjson graph multi: {nd_body}");
    let lines = parse_ndjson(&nd_body);
    assert!(
        lines.iter().any(|v| v["x"] == "nd_a" && v["y"] == "nd_b"),
        "{lines:?}"
    );

    let ws_multi = send_ws(
        &server,
        "GRAPH INSERT EDGE IN 'urr_graph' FROM 'ws_m1' TO 'ws_m2' TYPE 'follows'; MATCH (x)-[:follows]->(y) RETURN x, y",
    ).await;
    assert!(
        ws_multi.get("error").is_none(),
        "ws graph multi: {ws_multi}"
    );
    let multi_txt = ws_multi["result"].to_string();
    assert!(
        multi_txt.contains("ws_m1") && multi_txt.contains("ws_m2"),
        "{ws_multi}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_five_transports_atomic_rollback_on_mid_request_error() {
    let server = TestServer::start().await;
    setup_strict(&server, "urr_plain").await;
    server
        .exec("CREATE COLLECTION urr_chk (id TEXT PRIMARY KEY, n INT)")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION urr_chk ADD CONSTRAINT urr_pos CHECK (NEW.n > 0)")
        .await
        .unwrap();

    for t in Transport::ALL {
        let tag = t.tag();
        let bad_read = format!(
            "INSERT INTO urr_plain (id, n) VALUES ('br_{tag}', 1); SELECT * FROM urr_missing_{tag}"
        );
        run_on(&server, t, &bad_read)
            .await
            .expect_err("bad read must fail");
        assert_absent(&server, "urr_plain", &format!("br_{tag}")).await;

        let bad_chk = format!(
            "INSERT INTO urr_plain (id, n) VALUES ('ck_{tag}', 1); INSERT INTO urr_chk (id, n) VALUES ('ck_{tag}', -1)"
        );
        let chk_err = run_on(&server, t, &bad_chk)
            .await
            .expect_err("CHECK violation must fail");
        assert!(chk_err.contains("urr_pos"), "{t:?} CHECK error: {chk_err}");
        assert_absent(&server, "urr_plain", &format!("ck_{tag}")).await;

        let keep_id = format!("keep_{tag}");
        let trunc_id = format!("tr_{tag}");
        server
            .exec(&format!(
                "INSERT INTO urr_plain (id, n) VALUES ('{keep_id}', 77)"
            ))
            .await
            .unwrap();
        let bad_trunc = format!(
            "INSERT INTO urr_plain (id, n) VALUES ('{trunc_id}', 88); TRUNCATE urr_plain; SELECT * FROM urr_missing_{tag}"
        );
        run_on(&server, t, &bad_trunc)
            .await
            .expect_err("failing tail after TRUNCATE must error");
        assert_absent(&server, "urr_plain", &trunc_id).await;
        assert_col_eq(&server, "urr_plain", "n", &keep_id, "77").await;
        server
            .exec(&format!("DELETE FROM urr_plain WHERE id = '{keep_id}'"))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stateless_txn_wrapper_commit_rollback_and_policy_refusals() {
    let server = TestServer::start().await;
    for t in Transport::STATELESS {
        let coll = format!("urr_wrap_{}", t.tag());
        let commit_sql = format!(
            "BEGIN; CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict'); \
             INSERT INTO {coll} (id, v) VALUES ('w1', 7); COMMIT"
        );
        run_on(&server, t, &commit_sql)
            .await
            .unwrap_or_else(|e| panic!("{t:?} COMMIT wrapper: {e}"));
        assert_col_eq(&server, &coll, "v", "w1", "7").await;

        let rb_sql = format!("BEGIN; INSERT INTO {coll} (id, v) VALUES ('w2', 9); ROLLBACK");
        run_on(&server, t, &rb_sql)
            .await
            .unwrap_or_else(|e| panic!("{t:?} ROLLBACK wrapper: {e}"));
        assert_absent(&server, &coll, "w2").await;

        for (invalid, needle) in [
            (
                format!("BEGIN; INSERT INTO {coll} (id, v) VALUES ('w3', 1)"),
                "must be closed with COMMIT or ROLLBACK",
            ),
            (
                format!("BEGIN; BEGIN; INSERT INTO {coll} (id, v) VALUES ('w4', 1); COMMIT"),
                "nested or mid-request transaction control",
            ),
            (
                format!("INSERT INTO {coll} (id, v) VALUES ('w5', 1); COMMIT"),
                "requires a BEGIN ... COMMIT/ROLLBACK wrapper",
            ),
        ] {
            let err = run_on(&server, t, &invalid)
                .await
                .expect_err("invalid wrapper must refuse");
            if matches!(t, Transport::Http | Transport::Ndjson) {
                assert!(err.contains("status=501"), "{t:?} expected HTTP 501: {err}");
            }
            assert!(err.contains(needle), "{t:?} missing {needle:?}: {err}");
        }
    }

    let disabled = TestServer::start_with_txn_wrapper_stateless(false).await;
    setup_strict(&disabled, "urr_pol").await;
    for t in Transport::STATELESS {
        let sql = "BEGIN; INSERT INTO urr_pol (id, n) VALUES ('p1', 1); COMMIT";
        let err = run_on(&disabled, t, sql)
            .await
            .expect_err("disabled wrapper must fail");
        if matches!(t, Transport::Http | Transport::Ndjson) {
            assert!(err.contains("status=501"), "{t:?} expected HTTP 501: {err}");
        }
        assert!(
            err.to_lowercase().contains("stateless") || err.contains("disabled"),
            "{t:?}: {err}"
        );
        assert_absent(&disabled, "urr_pol", "p1").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_statement_naming_across_http_ndjson_ws_and_native() {
    let server = TestServer::start().await;
    for t in [
        Transport::Http,
        Transport::Ndjson,
        Transport::Ws,
        Transport::Native,
    ] {
        for sql in [
            "SELECT 1; SELECT * FROM urr_nonexistent_stmt2",
            "SELECT 1; SELECT 1 / 0",
        ] {
            let err = run_on(&server, t, sql).await.expect_err("must fail");
            assert!(
                err.contains("statement 2 of 2") && err.contains("at char"),
                "{t:?} missing StatementAt: {err}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_explicit_txn_batch_preserves_status_snapshot_and_abort_block() {
    let server = TestServer::start().await;
    let mut native = NativeClient::connect(&server).await;

    let batch = "BEGIN; CREATE COLLECTION urr_nat (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict'); \
                 INSERT INTO urr_nat (id, n) VALUES ('n1', 5), ('n2', 6); COMMIT";
    let resp = native.sql(batch).await;
    assert!(
        resp.error.is_none(),
        "native explicit batch: {:?}",
        resp.error
    );
    assert_eq!(resp.command.as_deref(), Some("INSERT"));
    assert_eq!(resp.rows_affected, Some(2));
    assert_eq!(resp.columns.as_deref(), Some(&["status".to_owned()][..]));
    assert_eq!(
        resp.rows,
        Some(vec![
            vec![NdbValue::String("BEGIN".into())],
            vec![NdbValue::String("CREATE COLLECTION".into())],
            vec![NdbValue::String("COMMIT".into())],
        ])
    );

    assert!(native.sql("BEGIN").await.error.is_none());
    assert!(
        native
            .sql("SELECT count(*) FROM urr_nat")
            .await
            .error
            .is_none()
    );
    server
        .exec("INSERT INTO urr_nat (id, n) VALUES ('ext', 99)")
        .await
        .unwrap();
    let multi_snap = native
        .sql("SELECT count(*) FROM urr_nat; SELECT count(*) FROM urr_nat")
        .await;
    assert!(multi_snap.error.is_none(), "{:?}", multi_snap.error);
    assert_eq!(
        multi_snap.rows,
        Some(vec![vec![NdbValue::Integer(2)], vec![NdbValue::Integer(2)]])
    );
    assert!(native.sql("COMMIT").await.error.is_none());

    assert!(native.sql("BEGIN").await.error.is_none());
    let err_batch = native
        .sql("INSERT INTO urr_nat (id, n) VALUES ('abort_me', 1); DROP COLLECTION urr_absent_tbl")
        .await
        .error
        .expect("DDL error must fail");
    assert!(
        err_batch.message.contains("statement 2 of 2"),
        "{err_batch:?}"
    );
    let after = native
        .sql("SELECT 1")
        .await
        .error
        .expect("aborted block must refuse");
    assert_eq!(after.code, "25P02");
    assert!(native.sql("ROLLBACK").await.error.is_none());
    assert_absent(&server, "urr_nat", "abort_me").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_simple_query_implicit_rollback_crdt_apply_and_leading_set() {
    let server = TestServer::start().await;
    setup_strict(&server, "urr_pg").await;
    server
        .exec("CREATE COLLECTION urr_crdt WITH (crdt=true)")
        .await
        .unwrap();

    let err = server
        .client
        .simple_query("INSERT INTO urr_pg (id, n) VALUES ('a', 1); SELECT * FROM urr_pg_absent")
        .await
        .expect_err("failing tail must error");
    assert_eq!(err.as_db_error().expect("db err").code().code(), "42P01");
    assert_absent(&server, "urr_pg", "a").await;

    let doc = loro::LoroDoc::new();
    let empty = doc.oplog_vv();
    let map = doc
        .get_map("urr_crdt")
        .insert_container("c1", loro::LoroMap::new())
        .expect("map");
    map.insert("id", "c1").unwrap();
    map.insert("status", "live").unwrap();
    doc.commit();
    let delta = hex::encode(doc.export(loro::ExportMode::updates(&empty)).unwrap());
    let crdt_err = server
        .client
        .simple_query(&format!(
            "SELECT crdt_apply('urr_crdt', 'c1', '{delta}'); SELECT 1"
        ))
        .await
        .expect_err("crdt_apply inside multi-stmt implicit txn must reject with 25001");
    assert_eq!(
        crdt_err.as_db_error().expect("db err").code().code(),
        "25001"
    );
    assert_absent(&server, "urr_crdt", "c1").await;

    server
        .client
        .simple_query(
            "SET statement_timeout = '5s'; INSERT INTO urr_pg (id, n) VALUES ('s_ok', 11)",
        )
        .await
        .expect("SET + INSERT commits");
    assert_col_eq(&server, "urr_pg", "n", "s_ok", "11").await;

    server
        .client
        .simple_query("SET statement_timeout = '5s'; INSERT INTO urr_pg (id, n) VALUES ('s_rb', 22); SELECT * FROM urr_pg_absent")
        .await
        .expect_err("SET + INSERT + bad SELECT must rollback");
    assert_absent(&server, "urr_pg", "s_rb").await;
}
