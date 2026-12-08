// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire correctness guards across transactions, session state,
//! async triggers, streaming headers, array DDL, indexes, CONVERT, and
//! MATERIALIZED_SUM.

use std::time::Duration;

use nodedb_test_support::native_harness::{open_trust_session, send_sql};
use nodedb_types::Value;
use nodedb_types::protocol::opcodes::ResponseStatus;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{AsyncMessage, NoTls};

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{RawPgConn, command_tags};

struct ListenerConn {
    client: tokio_postgres::Client,
    msg_rx: tokio::sync::mpsc::UnboundedReceiver<tokio_postgres::Notification>,
    task: tokio::task::JoinHandle<()>,
}

impl ListenerConn {
    async fn connect(port: u16) -> Self {
        let conn_str = format!("host=127.0.0.1 port={port} user=nodedb dbname=default");
        let (client, mut connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .expect("listener connect");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                match futures::future::poll_fn(|cx| connection.poll_message(cx)).await {
                    Some(Ok(AsyncMessage::Notification(n))) => {
                        let _ = tx.send(n);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => break,
                }
            }
        });
        Self {
            client,
            msg_rx: rx,
            task,
        }
    }

    async fn listen(&self, channel: &str) {
        self.client
            .simple_query(&format!("LISTEN {channel}"))
            .await
            .expect("LISTEN");
    }

    async fn collect(&mut self, window: Duration) -> Vec<tokio_postgres::Notification> {
        let _ = self.client.simple_query("SELECT 1").await;
        let deadline = tokio::time::Instant::now() + window;
        let mut out = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                break;
            }
            match tokio::time::timeout(left, self.msg_rx.recv()).await {
                Ok(Some(n)) => out.push(n),
                _ => break,
            }
        }
        out
    }
}

impl Drop for ListenerConn {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn fetch_metric(http_port: u16, name: &str) -> u64 {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", http_port))
        .await
        .expect("connect /metrics");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .expect("write /metrics request");
    let mut body = String::new();
    stream
        .read_to_string(&mut body)
        .await
        .expect("read /metrics");
    body.lines()
        .find_map(|line| {
            line.strip_prefix(name)
                .filter(|rest| rest.starts_with(' '))
                .and_then(|rest| rest.trim().parse::<u64>().ok())
        })
        .unwrap_or_else(|| panic!("metric {name} absent from {body}"))
}

async fn second_rw_session(
    server: &TestServer,
    user: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let pw = format!("{user}-pw-1");
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{pw}'"))
        .await
        .expect("CREATE USER");
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .expect("GRANT ROLE");
    server.connect_as(user, &pw).await.expect("connect_as")
}

async fn assert_fails_sqlstate(server: &TestServer, sql: &str, expected: &str) {
    let err = server
        .client
        .simple_query(sql)
        .await
        .expect_err(&format!("expected SQLSTATE {expected} for `{sql}`"));
    let actual = err
        .as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_else(|| format!("{err:?}"));
    assert_eq!(actual, expected, "`{sql}` error: {err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_commit_performs_full_rollback_cleanup() {
    let server = TestServer::start().await;
    let baseline = fetch_metric(server.http_port, "nodedb_active_txn_overlays").await;

    server
        .exec("CREATE COLLECTION abort_cleanup_tbl (id TEXT PRIMARY KEY, n INT)")
        .await
        .expect("create");
    server
        .exec("INSERT INTO abort_cleanup_tbl (id, n) VALUES ('seed', 1)")
        .await
        .expect("seed");

    let mut listener = ListenerConn::connect(server.pg_port).await;
    listener.listen("abort_ch").await;

    server.exec("BEGIN").await.expect("BEGIN");
    server
        .exec("INSERT INTO abort_cleanup_tbl (id, n) VALUES ('staged', 2)")
        .await
        .expect("insert");
    server
        .exec("NOTIFY abort_ch, 'must-discard'")
        .await
        .expect("NOTIFY");
    server
        .exec("CREATE COLLECTION abort_temp_ddl (id TEXT PRIMARY KEY)")
        .await
        .expect("DDL");
    server
        .exec("DECLARE cur_ephemeral CURSOR FOR SELECT id FROM abort_cleanup_tbl")
        .await
        .expect("cursor");
    server
        .exec("DECLARE cur_held CURSOR WITH HOLD FOR SELECT id FROM abort_cleanup_tbl")
        .await
        .expect("hold");
    assert!(
        server
            .exec("SELECT * FROM missing_relation_42")
            .await
            .is_err()
    );
    server.exec("COMMIT").await.expect("aborted COMMIT");

    assert!(
        listener
            .collect(Duration::from_millis(150))
            .await
            .is_empty()
    );
    assert!(server.exec("FETCH 1 FROM cur_ephemeral").await.is_err());
    assert!(server.exec("FETCH 1 FROM cur_held").await.is_ok());
    assert!(server.exec("SELECT id FROM abort_temp_ddl").await.is_err());
    assert_eq!(
        server
            .query_text("SELECT id FROM abort_cleanup_tbl WHERE id = 'staged'")
            .await
            .expect("select"),
        Vec::<String>::new()
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if fetch_metric(server.http_port, "nodedb_active_txn_overlays").await == baseline {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "DP overlay not dropped"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_to_savepoint_truncates_pending_notifies() {
    let server = TestServer::start().await;
    let mut listener = ListenerConn::connect(server.pg_port).await;
    listener.listen("sp_ch").await;

    server.exec("BEGIN").await.expect("BEGIN");
    server
        .exec("NOTIFY sp_ch, 'before-sp'")
        .await
        .expect("NOTIFY before savepoint");
    server.exec("SAVEPOINT sp1").await.expect("SAVEPOINT");
    server
        .exec("NOTIFY sp_ch, 'after-sp'")
        .await
        .expect("NOTIFY after savepoint");
    server
        .exec("ROLLBACK TO SAVEPOINT sp1")
        .await
        .expect("ROLLBACK TO SAVEPOINT");
    server.exec("COMMIT").await.expect("COMMIT");

    let got: Vec<String> = listener
        .collect(Duration::from_millis(200))
        .await
        .into_iter()
        .map(|n| n.payload().to_string())
        .collect();
    assert_eq!(got, vec!["before-sp".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unkeyed_columnar_and_kv_predicate_dml_detects_ssi_lost_update() {
    let server = TestServer::start().await;
    let (b, handle) = second_rw_session(&server, "ssi_pred_b").await;

    for (coll, ddl) in [
        (
            "ssi_col",
            "CREATE COLLECTION ssi_col COLUMNS (id TEXT, n INT) WITH (engine='columnar')",
        ),
        (
            "ssi_kv",
            "CREATE COLLECTION ssi_kv (id TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
        ),
    ] {
        server.exec(ddl).await.expect("create collection");
        server
            .exec(&format!("INSERT INTO {coll} (id, n) VALUES ('r1', 10)"))
            .await
            .expect("seed row");

        server.exec("BEGIN").await.expect("A BEGIN");
        server
            .exec(&format!("UPDATE {coll} SET n = 30 WHERE n = 10"))
            .await
            .expect("A unkeyed predicate update");

        b.simple_query("BEGIN").await.expect("B BEGIN");
        b.simple_query(&format!("UPDATE {coll} SET n = 20 WHERE id = 'r1'"))
            .await
            .expect("B update");
        b.simple_query("COMMIT").await.expect("B COMMIT");

        assert_fails_sqlstate(&server, "COMMIT", "40001").await;
    }

    drop(b);
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_txn_default_async_trigger_fires_once_on_explicit_commit() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION trg_src").await.expect("src");
    server.exec("CREATE COLLECTION trg_log").await.expect("log");
    server
        .exec(
            "CREATE TRIGGER async_audit AFTER INSERT ON trg_src FOR EACH ROW BEGIN \
                 INSERT INTO trg_log (id, src_id) VALUES (NEW.id || '_log', NEW.id); \
             END",
        )
        .await
        .expect("create trigger");

    server.exec("BEGIN").await.expect("BEGIN");
    server
        .exec("INSERT INTO trg_src (id) VALUES ('tx1')")
        .await
        .expect("in-txn INSERT");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (status, pre_body) = server.http_query("SELECT id FROM trg_log").await;
    assert_eq!(status, 200, "http pre-commit check: {pre_body}");
    let pre_json: serde_json::Value = serde_json::from_str(&pre_body).expect("json");
    assert_eq!(
        pre_json["rows"],
        serde_json::json!([]),
        "must wait for COMMIT"
    );

    server.exec("COMMIT").await.expect("COMMIT");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rows = server
            .query_text("SELECT id FROM trg_log")
            .await
            .expect("poll trg_log");
        if rows == vec!["tx1_log".to_string()] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "async trigger did not fire once after COMMIT: {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_block_clone_dml_returning_emits_rows_and_command_tags() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE cl_ret_src",
        "USE DATABASE cl_ret_src",
        "CREATE COLLECTION items (id TEXT PRIMARY KEY, qty INT) WITH (engine='document_strict')",
        "INSERT INTO items (id, qty) VALUES ('a', 1), ('b', 2)",
        "USE DATABASE default",
        "CLONE DATABASE cl_ret_dst FROM cl_ret_src LATEST",
    ] {
        server.exec(sql).await.expect("clone fixture setup");
    }

    let mut conn = RawPgConn::connect(server.pg_port, "nodedb", "cl_ret_dst").await;
    conn.simple_query("BEGIN").await;
    let upd = conn
        .simple_query("UPDATE items SET qty = 99 WHERE id = 'a' RETURNING id, qty")
        .await;
    assert_eq!(command_tags(&upd), vec!["UPDATE 1".to_string()]);
    assert_eq!(upd.iter().filter(|(t, _)| *t == b'D').count(), 1);

    let del = conn
        .simple_query("DELETE FROM items WHERE id = 'b' RETURNING id, qty")
        .await;
    assert_eq!(command_tags(&del), vec!["DELETE 1".to_string()]);
    assert_eq!(del.iter().filter(|(t, _)| *t == b'D').count(), 1);
    conn.simple_query("COMMIT").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_row_select_point_get_and_native_stream_preserve_column_headers() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION hdr_tbl (id TEXT PRIMARY KEY, val INT) WITH (engine='document_strict')")
        .await
        .expect("create strict table");

    for sql in [
        "SELECT id, val FROM hdr_tbl WHERE id = 'missing'",
        "SELECT id, val FROM hdr_tbl",
    ] {
        assert_eq!(
            server
                .query_column_names(sql)
                .await
                .expect("pgwire headers"),
            vec!["id".to_string(), "val".to_string()]
        );

        let (status, body) = server.http_query(sql).await;
        assert_eq!(status, 200, "http `{sql}`: {body}");
        let parsed: serde_json::Value = serde_json::from_str(&body).expect("http json");
        assert_eq!(parsed["columns"], serde_json::json!(["id", "val"]));
        assert_eq!(parsed["rows"], serde_json::json!([]));
    }

    let mut native = open_trust_session(server.native_port, "nodedb").await;
    for (seq, sql) in [
        (2u64, "SELECT id, val FROM hdr_tbl WHERE id = 'missing'"),
        (3u64, "SELECT id, val FROM hdr_tbl"),
    ] {
        let resp = send_sql(&mut native, seq, sql).await;
        assert_eq!(resp.status, ResponseStatus::Ok, "{sql}: {resp:?}");
        assert_eq!(
            resp.columns,
            Some(vec!["id".to_string(), "val".to_string()]),
            "native `{sql}` must preserve column headers"
        );
        assert_eq!(resp.rows.unwrap_or_default(), Vec::<Vec<Value>>::new());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alter_array_acknowledges_cleanly_across_transports() {
    let server = TestServer::start().await;
    server
        .exec("CREATE ARRAY arr_ack DIMS (x INT64 [0..7]) ATTRS (v INT64) TILE_EXTENTS (4)")
        .await
        .expect("CREATE ARRAY");

    server
        .http_exec("ALTER ARRAY arr_ack SET (audit_retain_ms = 5000)")
        .await;
    let mut native = open_trust_session(server.native_port, "nodedb").await;
    let resp = send_sql(
        &mut native,
        2,
        "ALTER ARRAY arr_ack SET (audit_retain_ms = 8000)",
    )
    .await;
    assert_eq!(
        resp.status,
        ResponseStatus::Ok,
        "native ALTER ARRAY: {resp:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phantom_columnar_family_indexes_and_bad_converts_refused_0a000() {
    let server = TestServer::start().await;
    for ddl in [
        "CREATE COLLECTION idx_col COLUMNS (id TEXT, v INT) WITH (engine='columnar')",
        "CREATE COLLECTION idx_ts (ts BIGINT TIME_KEY, v FLOAT) WITH (engine='timeseries')",
        "CREATE COLLECTION idx_sp (id TEXT, geom GEOMETRY SPATIAL_INDEX) WITH (engine='spatial')",
        "CREATE COLLECTION src_kv (id TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')",
        "CREATE COLLECTION doc_pop (id TEXT PRIMARY KEY, v INT)",
        "CREATE COLLECTION doc_empty (id TEXT PRIMARY KEY, v INT)",
    ] {
        server.exec(ddl).await.expect("create fixture collection");
    }
    server
        .exec("INSERT INTO doc_pop (id, v) VALUES ('d1', 1)")
        .await
        .expect("populate doc_pop");

    for sql in [
        "CREATE INDEX idx_c_v ON idx_col (v)",
        "CREATE UNIQUE INDEX uq_c_v ON idx_col (v)",
        "CREATE INDEX IF NOT EXISTS idx_ts_v ON idx_ts (v)",
        "CREATE UNIQUE INDEX uq_sp_id ON idx_sp (id)",
        "CONVERT COLLECTION src_kv TO document_schemaless",
        "CONVERT COLLECTION idx_col TO document_schemaless",
        "CONVERT COLLECTION idx_ts TO document_schemaless",
        "CONVERT COLLECTION idx_sp TO document_schemaless",
        "CONVERT COLLECTION doc_pop TO kv (id TEXT, v INT)",
    ] {
        assert_fails_sqlstate(&server, sql, "0A000").await;
    }

    server
        .exec("CONVERT COLLECTION doc_empty TO kv (id TEXT, v INT)")
        .await
        .expect("empty document collection converts to kv");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_enforces_engine_emptiness_and_supports_int_bool_keys() {
    let server = TestServer::start().await;
    for ddl in [
        "CREATE COLLECTION ms_doc_tgt (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        "CREATE COLLECTION ms_doc_pop (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) WITH (engine='document_strict')",
        "CREATE COLLECTION ms_kv (id TEXT PRIMARY KEY, account_id TEXT, amount INT) WITH (engine='kv')",
        "CREATE COLLECTION ms_col COLUMNS (id TEXT, account_id TEXT, amount INT) WITH (engine='columnar')",
    ] {
        server.exec(ddl).await.expect("create guard fixture");
    }
    server
        .exec("INSERT INTO ms_doc_pop (id, account_id, amount) VALUES ('s1', 'a1', 5)")
        .await
        .expect("seed non-empty source");

    for bad_ddl in [
        "ALTER COLLECTION ms_kv ADD COLUMN bal DECIMAL MATERIALIZED_SUM SOURCE ms_doc_tgt ON ms_doc_tgt.account_id = ms_kv.id VALUE ms_doc_tgt.amount",
        "ALTER COLLECTION ms_col ADD COLUMN bal DECIMAL MATERIALIZED_SUM SOURCE ms_doc_tgt ON ms_doc_tgt.account_id = ms_col.id VALUE ms_doc_tgt.amount",
        "ALTER COLLECTION ms_doc_tgt ADD COLUMN bal1 DECIMAL MATERIALIZED_SUM SOURCE ms_kv ON ms_kv.account_id = ms_doc_tgt.id VALUE ms_kv.amount",
        "ALTER COLLECTION ms_doc_tgt ADD COLUMN bal2 DECIMAL MATERIALIZED_SUM SOURCE ms_col ON ms_col.account_id = ms_doc_tgt.id VALUE ms_col.amount",
        "ALTER COLLECTION ms_doc_tgt ADD COLUMN bal3 DECIMAL MATERIALIZED_SUM SOURCE ms_doc_pop ON ms_doc_pop.account_id = ms_doc_tgt.id VALUE ms_doc_pop.amount",
    ] {
        assert_fails_sqlstate(&server, bad_ddl, "0A000").await;
    }

    for ddl in [
        "CREATE COLLECTION ms_int_acct (id INT PRIMARY KEY) WITH (engine='document_strict')",
        "CREATE COLLECTION ms_int_post (id TEXT PRIMARY KEY, account_id INT, amount DECIMAL) WITH (engine='document_strict')",
        "ALTER COLLECTION ms_int_acct ADD COLUMN balance DECIMAL MATERIALIZED_SUM SOURCE ms_int_post ON ms_int_post.account_id = ms_int_acct.id VALUE ms_int_post.amount",
        "INSERT INTO ms_int_acct (id, balance) VALUES (42, 0)",
        "INSERT INTO ms_int_post (id, account_id, amount) VALUES ('p1', 42, 12.5), ('p2', 42, 7.5)",
        "CREATE COLLECTION ms_bool_acct (id BOOLEAN PRIMARY KEY) WITH (engine='document_strict')",
        "CREATE COLLECTION ms_bool_post (id TEXT PRIMARY KEY, flag BOOLEAN, amount DECIMAL) WITH (engine='document_strict')",
        "ALTER COLLECTION ms_bool_acct ADD COLUMN balance DECIMAL MATERIALIZED_SUM SOURCE ms_bool_post ON ms_bool_post.flag = ms_bool_acct.id VALUE ms_bool_post.amount",
        "INSERT INTO ms_bool_acct (id, balance) VALUES (true, 0)",
        "INSERT INTO ms_bool_post (id, flag, amount) VALUES ('b1', true, 10)",
    ] {
        server.exec(ddl).await.expect("int/bool materialized sum");
    }

    let int_bal: f64 = server
        .query_text("SELECT balance FROM ms_int_acct WHERE id = 42")
        .await
        .expect("int sum")[0]
        .parse()
        .expect("numeric int balance");
    assert!((int_bal - 20.0).abs() < 1e-9, "got {int_bal}");

    let bool_bal: f64 = server
        .query_text("SELECT balance FROM ms_bool_acct WHERE id = true")
        .await
        .expect("bool sum")[0]
        .parse()
        .expect("numeric bool balance");
    assert!((bool_bal - 10.0).abs() < 1e-9, "got {bool_bal}");
    for verify_sql in [
        "SELECT VERIFY_BALANCE('ms_int_acct', 'balance')",
        "SELECT VERIFY_BALANCE('ms_bool_acct', 'balance')",
    ] {
        let out = server.query_text(verify_sql).await.expect("VERIFY_BALANCE");
        let parsed: serde_json::Value = serde_json::from_str(&out[0]).expect("verify JSON");
        assert_eq!(parsed["valid"], serde_json::json!(true), "{out:?}");
        assert_eq!(parsed["discrepancies"], serde_json::json!(0), "{out:?}");
    }
}
