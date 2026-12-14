// SPDX-License-Identifier: BUSL-1.1

//! `POST /v1/emergency/unlock` lifts a lockdown with the break-glass key.
//!
//! The route does not exist without a key file and for a peer outside the
//! allow list. A wrong key counts against the peer, and a request with no key
//! counts for nothing.

use std::path::Path;

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";
const KEY: &str = "0123456789abcdef0123456789abcdef0123";
const WRONG: &str = "wrong-key-0123456789abcdef0123456789";

fn emergency_body(key_file: &Path, allow_from: &str, max_failures: u32) -> String {
    format!(
        "break_glass_key_file = \"{}\"\nbreak_glass_allow_from = {allow_from}\nbreak_glass_max_failures = {max_failures}\n",
        key_file.display()
    )
}

fn write_key(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("break-glass.key");
    std::fs::write(&path, format!("{KEY}\n")).expect("write the key file");
    path
}

async fn post(server: &TestServer, authorization: Option<String>) -> reqwest::Response {
    let mut request =
        reqwest::Client::new().post(format!("{}/v1/emergency/unlock", server.http_url()));
    if let Some(value) = authorization {
        request = request.header("Authorization", value);
    }
    request.send().await.expect("send the request")
}

/// A user and a lockdown that the break-glass key is meant to lift.
async fn lock_with_a_user(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION bg_t (id INT PRIMARY KEY, n INT)",
        &format!("CREATE USER bg_user PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO bg_user",
        "EMERGENCY LOCKDOWN REASON 'drill' TRANSIENT",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn user_reads(server: &TestServer) -> bool {
    let Ok((user, handle)) = server.connect_as("bg_user", PASSWORD).await else {
        return false;
    };
    let ok = user.simple_query("SELECT n FROM bg_t").await.is_ok();
    handle.abort();
    ok
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_key_file_the_route_does_not_exist() {
    let server = TestServer::start().await;
    let response = post(&server, Some(format!("BreakGlass {KEY}"))).await;
    assert_eq!(response.status(), 404);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_outside_the_allow_list_sees_nothing_even_with_the_key() {
    let dir = tempfile::tempdir().expect("dir");
    let key = write_key(dir.path());
    let server =
        TestServer::start_with_emergency(&emergency_body(&key, "[\"10.99.0.0/16\"]", 5)).await;
    let response = post(&server, Some(format!("BreakGlass {KEY}"))).await;
    assert_eq!(response.status(), 404);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_right_key_lifts_the_lockdown() {
    let dir = tempfile::tempdir().expect("dir");
    let key = write_key(dir.path());
    let server = TestServer::start_with_emergency(&emergency_body(
        &key,
        "[\"127.0.0.1/32\", \"::1/128\"]",
        5,
    ))
    .await;
    lock_with_a_user(&server).await;
    assert!(!user_reads(&server).await, "the user is locked out");

    // Requests with no key are no attempt: ten of them lock nobody out.
    for _ in 0..10 {
        assert_eq!(post(&server, None).await.status(), 401);
    }
    let response = post(&server, Some(format!("BreakGlass {KEY}"))).await;
    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.expect("json body");
    assert_eq!(body["unlocked"], true);
    assert!(user_reads(&server).await, "the user reads after the unlock");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_keys_lock_the_peer_out_even_for_the_right_key() {
    let dir = tempfile::tempdir().expect("dir");
    let key = write_key(dir.path());
    let server = TestServer::start_with_emergency(&emergency_body(
        &key,
        "[\"127.0.0.1/32\", \"::1/128\"]",
        2,
    ))
    .await;
    lock_with_a_user(&server).await;

    for _ in 0..2 {
        let response = post(&server, Some(format!("BreakGlass {WRONG}"))).await;
        assert_eq!(response.status(), 401);
    }
    let response = post(&server, Some(format!("BreakGlass {KEY}"))).await;
    assert_eq!(response.status(), 429);
    assert!(
        !user_reads(&server).await,
        "a locked-out peer does not unlock the node"
    );
}
