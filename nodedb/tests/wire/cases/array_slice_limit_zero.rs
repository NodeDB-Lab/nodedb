// SPDX-License-Identifier: BUSL-1.1

//! `ARRAY_SLICE` with a limit of 0 returns no rows on pgwire simple, pgwire
//! extended, HTTP, NDJSON and native, on the current and all-versions reads.
//! A `NULL` or omitted limit is unlimited.

use nodedb_test_support::native_harness::{open_trust_session, send_sql};
use nodedb_types::protocol::opcodes::ResponseStatus;

use crate::harness::TestServer;

const SLICE_ZERO: &str = "SELECT * FROM ARRAY_SLICE('slice_lim0', '{x: [0, 3]}', '*', 0)";
const SLICE_NULL: &str = "SELECT * FROM ARRAY_SLICE('slice_lim0', '{x: [0, 3]}', '*', NULL)";

async fn seed(server: &TestServer) {
    server
        .exec("CREATE ARRAY slice_lim0 DIMS (x INT64 [0..3]) ATTRS (v INT64) TILE_EXTENTS (4)")
        .await
        .expect("create array");
    server
        .exec(
            "INSERT INTO ARRAY slice_lim0 \
             COORDS (0) VALUES (10), COORDS (1) VALUES (20), \
             COORDS (2) VALUES (30), COORDS (3) VALUES (40)",
        )
        .await
        .expect("insert cells");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn array_slice_limit_zero_returns_no_rows_on_every_transport() {
    let server = TestServer::start().await;
    seed(&server).await;

    // pgwire simple
    for sql in [
        SLICE_ZERO.to_string(),
        format!("{SLICE_ZERO} LIMIT 10"),
        format!("{SLICE_ZERO} AS OF SYSTEM TIME NULL"),
    ] {
        let rows = server.query_rows(&sql).await.expect("limit 0");
        assert!(rows.is_empty(), "pgwire simple {sql}: {rows:?}");
    }
    for sql in [
        SLICE_NULL,
        "SELECT * FROM ARRAY_SLICE('slice_lim0', '{x: [0, 3]}')",
    ] {
        let rows = server.query_rows(sql).await.expect("unlimited slice");
        assert_eq!(rows.len(), 4, "pgwire simple {sql}: {rows:?}");
    }

    // pgwire extended
    let ext_rows = server
        .client
        .query(SLICE_ZERO, &[])
        .await
        .expect("pgwire extended limit 0");
    assert!(ext_rows.is_empty(), "pgwire extended limit 0: {ext_rows:?}");

    // HTTP /v1/query
    let (status, body) = server.http_query(SLICE_ZERO).await;
    assert_eq!(status, 200, "http limit 0: {body}");
    let json: serde_json::Value = serde_json::from_str(&body).expect("http json");
    assert_eq!(json["rows"].as_array().map(Vec::len), Some(0), "{json}");

    let (status_null, body_null) = server.http_query(SLICE_NULL).await;
    assert_eq!(status_null, 200, "http limit NULL: {body_null}");
    let json_null: serde_json::Value = serde_json::from_str(&body_null).expect("http json null");
    assert_eq!(
        json_null["rows"].as_array().map(Vec::len),
        Some(4),
        "{json_null}"
    );

    // NDJSON /v1/query/stream
    let ndjson_resp = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/v1/query/stream",
            server.http_port
        ))
        .json(&serde_json::json!({ "sql": SLICE_ZERO }))
        .send()
        .await
        .expect("ndjson request");
    assert!(ndjson_resp.status().is_success());
    let ndjson_body = ndjson_resp.text().await.expect("ndjson text");
    let ndjson_lines: Vec<&str> = ndjson_body
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    assert!(
        ndjson_lines.is_empty(),
        "ndjson limit 0 expected 0 lines, got {ndjson_lines:?}"
    );

    // native wire
    let mut native = open_trust_session(server.native_port, "nodedb").await;
    let native_resp = send_sql(&mut native, 2, SLICE_ZERO).await;
    assert_eq!(
        native_resp.status,
        ResponseStatus::Ok,
        "native error: {:?}",
        native_resp.error
    );
    assert!(
        native_resp.rows.as_deref().unwrap_or(&[]).is_empty(),
        "native limit 0: {:?}",
        native_resp.rows
    );
}
