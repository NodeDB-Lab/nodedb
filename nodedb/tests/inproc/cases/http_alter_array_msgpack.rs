// SPDX-License-Identifier: BUSL-1.1

//! `ALTER ARRAY` must emit a MessagePack count payload (`{"altered": 1}`),
//! not raw 8-byte little-endian `u64` bytes, so HTTP `/v1/query` decodes a
//! clean structured acknowledgment rather than base64 binary garbage.

use std::sync::Arc;
use std::time::Duration;

use nodedb::config::auth::AuthMode;
use nodedb_test_support::booted_state::{BootOptions, BootedState};

async fn start_http() -> (
    std::net::SocketAddr,
    tokio::task::JoinHandle<()>,
    BootedState,
) {
    let shared = BootedState::boot(BootOptions::default());
    shared
        .credentials
        .bootstrap_trust_superuser("nodedb")
        .expect("bootstrap trust superuser");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let local_addr = listener.local_addr().expect("local addr");

    let (bus, _) = nodedb::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
    let shared_http = Arc::clone(&*shared);
    let handle = tokio::spawn(async move {
        nodedb::control::server::http::server::run_with_listener(
            listener,
            shared_http,
            AuthMode::Trust,
            None,
            bus,
        )
        .await
        .ok();
    });

    tokio::time::sleep(Duration::from_millis(40)).await;
    (local_addr, handle, shared)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_alter_array_returns_msgpack_json_row_instead_of_base64_bytes() {
    let (addr, _handle, _shared) = start_http().await;
    let url = format!("http://{addr}/v1/query");
    let client = reqwest::Client::new();

    let create_sql = "CREATE ARRAY alter_http_arr \
                      DIMS (x INT64 [0..100]) \
                      ATTRS (v FLOAT64) \
                      TILE_EXTENTS (10) \
                      WITH (audit_retain_ms = 1000, minimum_audit_retain_ms = 0)";
    let create_resp = client
        .post(&url)
        .json(&serde_json::json!({ "sql": create_sql }))
        .send()
        .await
        .expect("CREATE ARRAY");
    assert_eq!(create_resp.status(), reqwest::StatusCode::OK);

    let alter_resp = client
        .post(&url)
        .json(&serde_json::json!({
            "sql": "ALTER ARRAY alter_http_arr SET (audit_retain_ms = 5000)"
        }))
        .send()
        .await
        .expect("ALTER ARRAY");
    assert_eq!(alter_resp.status(), reqwest::StatusCode::OK);

    let body: serde_json::Value = alter_resp.json().await.expect("parse HTTP JSON");
    let text = body.to_string();
    assert!(
        text.contains("altered") && !text.contains("AAAAAAAAAAA"),
        "ALTER ARRAY must emit structured MessagePack count, got: {body}"
    );
}
