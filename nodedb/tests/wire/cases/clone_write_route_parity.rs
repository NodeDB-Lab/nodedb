// SPDX-License-Identifier: BUSL-1.1

//! Route parity for clone write checks across all execution transports:
//! pgwire, HTTP `/v1/query`, HTTP NDJSON `/v1/query/stream`, WebSocket `/v1/ws`,
//! Native SQL (`statement_exec::dispatch`), and Native direct ops
//! (`direct_orchestrated` / `raw_dispatch`).
//!
//! Predicate writes under an RLS write policy must enforce clone checks BEFORE
//! resolving target rows via `write_resolve`, never skipping `intercept_and_authorize`
//! when targeting a shadowed clone.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb::bridge::scan_filter::{FilterOp, ScanFilter};
use nodedb_test_support::native_harness::{do_handshake, send_request, send_sql};
use nodedb_types::Value;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{AuthMethod, HelloFrame, OpCode};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Message, http};

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-secret", std::process::id())
}

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e}"));
}

async fn run_pgwire_sqlstate(
    server: &TestServer,
    user: &str,
    password: &str,
    database: &str,
    sql: &str,
) -> Result<(), String> {
    let (client, handle) = server
        .connect_as_database(user, password, database)
        .await
        .unwrap_or_else(|e| panic!("pgwire connect as {user}: {e}"));
    let res = client
        .simple_query(sql)
        .await
        .map(|_| ())
        .map_err(|e| match e.as_db_error() {
            Some(db) => db.code().code().to_string(),
            None => format!("{e:?}"),
        });
    drop(client);
    handle.abort();
    res
}

async fn post_http_query(
    server: &TestServer,
    token: &str,
    database: &str,
    sql: &str,
) -> (u16, String) {
    let resp = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/query", server.http_port))
        .bearer_auth(token)
        .header("X-NodeDB-Database", database)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .unwrap_or_else(|e| panic!("POST /v1/query `{sql}`: {e}"));
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    (status, body)
}

async fn post_ndjson_query(
    server: &TestServer,
    token: &str,
    database: &str,
    sql: &str,
) -> (u16, String) {
    let resp = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/v1/query/stream",
            server.http_port
        ))
        .bearer_auth(token)
        .header("X-NodeDB-Database", database)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .unwrap_or_else(|e| panic!("POST /v1/query/stream `{sql}`: {e}"));
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    (status, body)
}

async fn ws_query(
    server: &TestServer,
    token: &str,
    database: &str,
    sql: &str,
) -> serde_json::Value {
    let mut request = format!("ws://127.0.0.1:{}/v1/ws", server.http_port)
        .into_client_request()
        .expect("WS request");
    request.headers_mut().insert(
        http::header::AUTHORIZATION,
        http::HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
    );
    request.headers_mut().insert(
        http::header::HeaderName::from_static("x-nodedb-database"),
        http::HeaderValue::from_str(database).expect("database header"),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("authenticated WS connect");
    let frame = serde_json::json!({ "id": 1, "method": "query", "params": { "sql": sql } });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("WS send");
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(20), ws.next())
            .await
            .expect("WS timeout")
            .expect("WS closed")
            .expect("WS read");
        let Message::Text(text) = msg else {
            continue;
        };
        let decoded: serde_json::Value = serde_json::from_str(&text).expect("WS JSON frame");
        if decoded["id"] == 1 {
            return decoded;
        }
    }
}

async fn open_native_clone_session(server: &TestServer, user: &str, database: &str) -> TcpStream {
    let addr = format!("127.0.0.1:{}", server.native_port)
        .parse()
        .expect("native addr");
    let (mut stream, _) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    let auth = send_request(
        &mut stream,
        1,
        OpCode::Auth,
        TextFields {
            auth: Some(AuthMethod::Trust {
                username: user.to_string(),
            }),
            database: Some(database.to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        auth.status,
        ResponseStatus::Ok,
        "native auth failed: {auth:?}"
    );
    stream
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn predicate_writes_on_policed_shadowed_clones_enforce_clone_checks_on_all_transports() {
    let server = TestServer::start().await;
    let bob = "cwrp_bob";
    let bob_pw = test_secret(bob);

    for sql in [
        "CREATE DATABASE cwrp_src",
        "USE DATABASE cwrp_src",
        "CREATE COLLECTION metrics COLUMNS (id TEXT, owner TEXT, val INT) WITH (engine='columnar')",
        "CREATE COLLECTION notes (id TEXT PRIMARY KEY, owner TEXT, body TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION kv_items (id TEXT PRIMARY KEY, owner TEXT, val TEXT) WITH (engine='kv')",
        &format!(
            "INSERT INTO metrics (id, owner, val) VALUES \
             ('m_alice', 'alice', 10), ('m_bob', '{bob}', 20)"
        ),
        &format!(
            "INSERT INTO notes (id, owner, body) VALUES \
             ('n_alice', 'alice', 'orig_a'), ('n_bob', '{bob}', 'orig_b')"
        ),
        &format!(
            "INSERT INTO kv_items (id, owner, val) VALUES \
             ('k_alice', 'alice', 'orig_a'), ('k_bob', '{bob}', 'orig_b')"
        ),
        "USE DATABASE default",
        "CLONE DATABASE cwrp_clone FROM cwrp_src LATEST",
        "USE DATABASE cwrp_clone",
        "CREATE RLS POLICY p_metrics ON metrics FOR WRITE USING (owner = $auth.username)",
        "CREATE RLS POLICY p_notes ON notes FOR WRITE USING (owner = $auth.username)",
        "CREATE RLS POLICY p_kv ON kv_items FOR WRITE USING (owner = $auth.username)",
        &format!("CREATE USER {bob} WITH PASSWORD '{bob_pw}' ROLE readwrite"),
        &format!("GRANT ALL ON DATABASE cwrp_src TO {bob}"),
        &format!("GRANT ALL ON DATABASE cwrp_clone TO {bob}"),
    ] {
        exec(&server, sql).await;
    }

    let token = server
        .query_named_rows(&format!("CREATE API KEY FOR {bob}"))
        .await
        .expect("CREATE API KEY")
        .first()
        .and_then(|row| row.get("api_key"))
        .cloned()
        .expect("api_key row");

    let col_upd = format!("UPDATE metrics SET val = 99 WHERE owner = '{bob}'");
    let col_del = "DELETE FROM metrics WHERE owner = 'alice'";
    let doc_bulk_upd = format!("UPDATE notes SET body = 'bulk' WHERE owner = '{bob}'");
    let kv_del_alice = "DELETE FROM kv_items WHERE id = 'k_alice'";

    // 1. pgwire: columnar & document bulk predicate writes must return 55006;
    //    point update on Bob's source row runs copy-up before write_resolve and succeeds.
    assert_eq!(
        run_pgwire_sqlstate(&server, bob, &bob_pw, "cwrp_clone", &col_upd).await,
        Err("55006".to_string())
    );
    assert_eq!(
        run_pgwire_sqlstate(&server, bob, &bob_pw, "cwrp_clone", &doc_bulk_upd).await,
        Err("55006".to_string())
    );
    assert_eq!(
        run_pgwire_sqlstate(
            &server,
            bob,
            &bob_pw,
            "cwrp_clone",
            &format!("UPDATE notes SET owner = '{bob}', body = 'stolen' WHERE id = 'n_alice'")
        )
        .await,
        Err("55006".to_string())
    );
    run_pgwire_sqlstate(
        &server,
        bob,
        &bob_pw,
        "cwrp_clone",
        "UPDATE notes SET body = 'bob_v2' WHERE id = 'n_bob'",
    )
    .await
    .expect("pgwire point update of Bob's source row must copy up then resolve");

    // 2. HTTP /v1/query
    for sql in [col_upd.as_str(), col_del, doc_bulk_upd.as_str()] {
        let (status, body) = post_http_query(&server, &token, "cwrp_clone", sql).await;
        assert_eq!(
            status, 409,
            "HTTP /v1/query `{sql}` must return 409: {body}"
        );
        assert!(
            body.contains("MATERIALIZE") || body.contains("1504"),
            "HTTP /v1/query `{sql}` must report materialize refusal: {body}"
        );
    }
    let (status, body) = post_http_query(&server, &token, "cwrp_clone", kv_del_alice).await;
    assert_eq!(
        status, 409,
        "HTTP KV delete of Alice row must return 409: {body}"
    );
    assert!(
        body.contains("MATERIALIZE") || body.contains("1504"),
        "HTTP KV delete of Alice row must report materialize refusal: {body}"
    );

    // 3. HTTP NDJSON /v1/query/stream
    for sql in [col_upd.as_str(), doc_bulk_upd.as_str()] {
        let (status, body) = post_ndjson_query(&server, &token, "cwrp_clone", sql).await;
        assert_eq!(status, 200, "NDJSON HTTP wrapper `{sql}`: {body}");
        assert!(
            body.contains("NDB-1504") || body.contains("MATERIALIZE"),
            "NDJSON `{sql}` must emit materialize error line: {body}"
        );
    }
    let (_, ndjson_kv) = post_ndjson_query(&server, &token, "cwrp_clone", kv_del_alice).await;
    assert!(
        ndjson_kv.contains("NDB-1504") || ndjson_kv.contains("MATERIALIZE"),
        "NDJSON `{kv_del_alice}` must emit materialize refusal line: {ndjson_kv}"
    );

    // 4. WebSocket /v1/ws
    for sql in [col_upd.as_str(), col_del, doc_bulk_upd.as_str()] {
        let frame = ws_query(&server, &token, "cwrp_clone", sql).await;
        let err = frame["error"]
            .as_str()
            .unwrap_or_else(|| panic!("WS `{sql}` must return error frame: {frame}"));
        assert!(
            err.contains("MATERIALIZE"),
            "WS `{sql}` must refuse with materialize error: {frame}"
        );
    }
    let ws_kv = ws_query(&server, &token, "cwrp_clone", kv_del_alice).await;
    assert!(
        ws_kv["error"]
            .as_str()
            .is_some_and(|e| e.contains("MATERIALIZE")),
        "WS `{kv_del_alice}` must fail with materialize refusal: {ws_kv}"
    );

    // 5. Native SQL (statement_exec::dispatch) + Native direct op (direct_orchestrated)
    let mut native_stream = open_native_clone_session(&server, bob, "cwrp_clone").await;
    let native_col = send_sql(&mut native_stream, 2, &col_upd).await;
    assert_eq!(
        native_col.error.as_ref().map(|e| e.code.as_str()),
        Some("55006"),
        "Native SQL `{col_upd}` must refuse with 55006: {native_col:?}"
    );
    let native_kv_del = send_sql(&mut native_stream, 3, kv_del_alice).await;
    assert_eq!(
        native_kv_del.error.as_ref().map(|e| e.code.as_str()),
        Some("55006"),
        "Native SQL `{kv_del_alice}` must refuse with 55006: {native_kv_del:?}"
    );

    let bulk_filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "owner".to_string(),
        op: FilterOp::Eq,
        value: Value::String(bob.to_string()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode bulk filter");
    let bulk_body = nodedb_types::value_to_msgpack(&Value::String("bulk_direct".to_string()))
        .expect("encode bulk update body");
    let direct_bulk = send_request(
        &mut native_stream,
        4,
        OpCode::DocumentBulkUpdate,
        TextFields {
            collection: Some("notes".into()),
            filters: Some(bulk_filters),
            updates: Some(vec![("body".to_string(), bulk_body)]),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        direct_bulk.error.as_ref().map(|e| e.code.as_str()),
        Some("55006"),
        "Native DocumentBulkUpdate (`direct_orchestrated`) must enforce clone check (55006): {direct_bulk:?}"
    );

    let direct_del_alice = send_request(
        &mut native_stream,
        5,
        OpCode::PointDelete,
        TextFields {
            collection: Some("kv_items".into()),
            document_id: Some("k_alice".into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        direct_del_alice.error.as_ref().map(|e| e.code.as_str()),
        Some("55006"),
        "Native PointDelete on policed KV Alice row must fail 55006: {direct_del_alice:?}"
    );
    let direct_del_absent = send_request(
        &mut native_stream,
        6,
        OpCode::PointDelete,
        TextFields {
            collection: Some("kv_items".into()),
            document_id: Some("k_missing".into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        direct_del_absent.error.as_ref().map(|e| e.code.as_str()),
        Some("55006"),
        "Native PointDelete on absent KV key under policy must fail 55006: {direct_del_absent:?}"
    );
    drop(native_stream);

    // Check clone and source integrity after all transport attempts.
    exec(&server, "USE DATABASE cwrp_clone").await;
    assert_eq!(
        server
            .query_rows("SELECT id, val FROM metrics ORDER BY id")
            .await
            .expect("select metrics"),
        vec![
            vec!["m_alice".to_string(), "10".to_string()],
            vec!["m_bob".to_string(), "20".to_string()],
        ]
    );
    let mut notes = server
        .query_rows("SELECT id, body FROM notes ORDER BY id")
        .await
        .expect("select notes");
    notes.sort();
    assert_eq!(
        notes,
        vec![
            vec!["n_alice".to_string(), "orig_a".to_string()],
            vec!["n_bob".to_string(), "bob_v2".to_string()],
        ]
    );
    assert_eq!(
        server
            .query_rows("SELECT id, val FROM kv_items ORDER BY id")
            .await
            .expect("select kv_items"),
        vec![
            vec!["k_alice".to_string(), "orig_a".to_string()],
            vec!["k_bob".to_string(), "orig_b".to_string()],
        ]
    );
    exec(&server, "USE DATABASE cwrp_src").await;
    assert_eq!(
        server
            .query_rows("SELECT id, body FROM notes ORDER BY id")
            .await
            .expect("select source notes"),
        vec![
            vec!["n_alice".to_string(), "orig_a".to_string()],
            vec!["n_bob".to_string(), "orig_b".to_string()],
        ]
    );
}
