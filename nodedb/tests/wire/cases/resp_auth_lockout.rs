// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying RESP `AUTH` enforces account lockout and applies the
//! shared 200 ms authentication floor across both wrong-password and locked
//! account rejections.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::harness::TestServer;
use crate::harness::resp_client::{Reply, RespClient};

const AUTH_FLOOR: Duration = Duration::from_millis(200);

fn test_secret(label: &str) -> String {
    format!("{label}-{}-secret", std::process::id())
}

fn resp_addr(server: &TestServer) -> SocketAddr {
    format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address must parse")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_auth_enforces_lockout_and_shared_timing_floor() {
    let server = TestServer::start_password().await;
    server
        .exec("CREATE COLLECTION lockout_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create lockout_kv");

    let valid_pw = test_secret("resp_lockout_ok");
    let wrong_pw = test_secret("resp_lockout_bad");
    server
        .create_user("resp_lockout_user", &valid_pw, "readwrite")
        .await;

    let mut client = RespClient::connect(resp_addr(&server)).await;

    // Five failed attempts exhaust max_failed_logins (= 5 in start_password).
    for attempt in 1..=5 {
        let start = Instant::now();
        let reply = client.cmd(&["AUTH", "resp_lockout_user", &wrong_pw]).await;
        let elapsed = start.elapsed();
        assert_eq!(
            reply,
            Reply::Error("WRONGPASS invalid username-password pair".to_string()),
            "attempt {attempt} expected WRONGPASS"
        );
        assert!(
            elapsed >= AUTH_FLOOR,
            "wrong-password attempt {attempt} took {elapsed:?} < {AUTH_FLOOR:?}"
        );
    }

    // Account is now locked: even the valid password must be refused with the
    // exact same error and hold the same timing floor.
    let mut locked_client = RespClient::connect(resp_addr(&server)).await;
    let start = Instant::now();
    let locked_reply = locked_client
        .cmd(&["AUTH", "resp_lockout_user", &valid_pw])
        .await;
    let elapsed = start.elapsed();
    assert_eq!(
        locked_reply,
        Reply::Error("WRONGPASS invalid username-password pair".to_string()),
        "locked account must return generic WRONGPASS, got {locked_reply:?}"
    );
    assert!(
        elapsed >= AUTH_FLOOR,
        "locked-account refusal took {elapsed:?} < {AUTH_FLOOR:?}"
    );

    // Locked-out connection must stay unauthenticated.
    let select = locked_client.cmd(&["SELECT", "lockout_kv"]).await;
    assert!(!select.is_error(), "SELECT before data op: {select:?}");
    let get = locked_client.cmd(&["GET", "any_key"]).await;
    assert!(
        matches!(&get, Reply::Error(msg) if msg.starts_with("NOPERM")),
        "unauthenticated GET after lockout refusal must fail with NOPERM, got {get:?}"
    );

    server.graceful_shutdown().await;
}
