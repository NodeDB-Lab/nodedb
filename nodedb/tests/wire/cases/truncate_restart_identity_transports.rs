// SPDX-License-Identifier: BUSL-1.1

//! `TRUNCATE ... RESTART IDENTITY` resets `SERIAL` sequences over HTTP
//! `/v1/query`, HTTP `/v1/query/stream` (NDJSON), and WebSocket RPC (`/v1/ws`),
//! while `TRUNCATE ... CONTINUE IDENTITY` leaves the sequence unchanged.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use crate::harness::TestServer;

/// Transport endpoint under test.
#[derive(Clone, Copy, Debug)]
enum Transport {
    HttpQuery,
    HttpStream,
    WsRpc,
}

/// Run `sql` over `transport`, failing if the transport returns an error
/// status, an NDJSON error line, or a WebSocket RPC error frame.
async fn run_on_transport(server: &TestServer, transport: Transport, sql: &str) {
    match transport {
        Transport::HttpQuery => server.http_exec(sql).await,
        Transport::HttpStream => {
            let response = reqwest::Client::new()
                .post(format!(
                    "http://127.0.0.1:{}/v1/query/stream",
                    server.http_port
                ))
                .json(&serde_json::json!({ "sql": sql }))
                .send()
                .await
                .unwrap_or_else(|e| panic!("POST /v1/query/stream {sql}: {e}"));
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            assert!(
                status.is_success(),
                "POST /v1/query/stream {sql} failed with {status}: {body}"
            );
            for line in body.lines().filter(|line| !line.trim().is_empty()) {
                let parsed: Value = serde_json::from_str(line)
                    .unwrap_or_else(|e| panic!("invalid NDJSON line for {sql}: {e}: {line}"));
                assert!(
                    parsed.get("error").is_none(),
                    "POST /v1/query/stream {sql} returned an error line: {parsed}"
                );
            }
        }
        Transport::WsRpc => {
            let url = format!("ws://127.0.0.1:{}/v1/ws", server.http_port);
            let (mut ws, _) = tokio_tungstenite::connect_async(url)
                .await
                .expect("connect the WebSocket RPC endpoint");
            let request = serde_json::json!({
                "id": 1,
                "method": "query",
                "params": { "sql": sql },
            });
            ws.send(Message::Text(request.to_string().into()))
                .await
                .unwrap_or_else(|e| panic!("send WS RPC {sql}: {e}"));
            loop {
                let message = tokio::time::timeout(Duration::from_secs(30), ws.next())
                    .await
                    .unwrap_or_else(|_| panic!("WS RPC timed out waiting for {sql}"))
                    .unwrap_or_else(|| panic!("WS RPC closed before answering {sql}"))
                    .unwrap_or_else(|e| panic!("read WS RPC answer for {sql}: {e}"));
                let Message::Text(text) = message else {
                    continue;
                };
                let frame: Value = serde_json::from_str(&text)
                    .unwrap_or_else(|e| panic!("invalid WS RPC JSON frame for {sql}: {e}: {text}"));
                if frame["id"] == 1 {
                    assert!(
                        frame.get("error").is_none(),
                        "WS RPC {sql} returned an error frame: {frame}"
                    );
                    return;
                }
            }
        }
    }
}

/// Values of the `SERIAL` column `id`, sorted ascending.
async fn serial_ids(server: &TestServer, collection: &str) -> Vec<String> {
    server
        .query_text(&format!("SELECT id FROM {collection} ORDER BY id"))
        .await
        .unwrap_or_else(|e| panic!("read serial ids from {collection}: {e}"))
}

/// Insert one row into `collection`, letting `id SERIAL` allocate.
async fn insert_row(server: &TestServer, collection: &str, value: &str) {
    server
        .exec(&format!("INSERT INTO {collection} (v) VALUES ('{value}')"))
        .await
        .unwrap_or_else(|e| panic!("insert into {collection}: {e}"));
}

/// Verify `CONTINUE IDENTITY` preserves the sequence counter while
/// `RESTART IDENTITY` resets it to 1 on `collection` over `transport`.
async fn assert_identity_behavior(
    server: &TestServer,
    transport: Transport,
    collection: &str,
    create_sql: &str,
) {
    server
        .exec(create_sql)
        .await
        .unwrap_or_else(|e| panic!("create {collection}: {e}"));

    insert_row(server, collection, "a").await;
    insert_row(server, collection, "b").await;
    assert_eq!(serial_ids(server, collection).await, ["1", "2"]);

    run_on_transport(
        server,
        transport,
        &format!("TRUNCATE {collection} CONTINUE IDENTITY"),
    )
    .await;
    assert!(
        serial_ids(server, collection).await.is_empty(),
        "{transport:?}: CONTINUE IDENTITY must remove all rows from {collection}"
    );

    insert_row(server, collection, "c").await;
    assert_eq!(
        serial_ids(server, collection).await,
        ["3"],
        "{transport:?}: CONTINUE IDENTITY must not reset SERIAL sequence on {collection}"
    );

    run_on_transport(
        server,
        transport,
        &format!("TRUNCATE {collection} RESTART IDENTITY"),
    )
    .await;
    assert!(
        serial_ids(server, collection).await.is_empty(),
        "{transport:?}: RESTART IDENTITY must remove all rows from {collection}"
    );

    insert_row(server, collection, "d").await;
    insert_row(server, collection, "e").await;
    assert_eq!(
        serial_ids(server, collection).await,
        ["1", "2"],
        "{transport:?}: RESTART IDENTITY must reset SERIAL sequence to 1 on {collection}"
    );
}

/// Exercise both schemaless and strict `SERIAL` collections on `transport`.
async fn verify_transport(transport: Transport, prefix: &str) {
    let server = TestServer::start().await;
    let schemaless = format!("{prefix}_schemaless");
    let strict = format!("{prefix}_strict");

    assert_identity_behavior(
        &server,
        transport,
        &schemaless,
        &format!("CREATE COLLECTION {schemaless} FIELDS (id SERIAL, v TEXT)"),
    )
    .await;

    assert_identity_behavior(
        &server,
        transport,
        &strict,
        &format!(
            "CREATE COLLECTION {strict} (id SERIAL PRIMARY KEY, v TEXT) \
             WITH (engine='document_strict')"
        ),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_query_truncate_restart_and_continue_identity() {
    verify_transport(Transport::HttpQuery, "tri_http_query").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_stream_truncate_restart_and_continue_identity() {
    verify_transport(Transport::HttpStream, "tri_http_stream").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_rpc_truncate_restart_and_continue_identity() {
    verify_transport(Transport::WsRpc, "tri_ws_rpc").await;
}
