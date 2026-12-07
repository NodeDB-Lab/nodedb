// SPDX-License-Identifier: BUSL-1.1

//! Wire test verifying RESP `AUTH` consults the pre-authentication per-IP
//! login admission window, returning a retryable refusal without checking
//! credentials and recording audit events when closed.

use std::net::SocketAddr;

use crate::harness::TestServer;
use crate::harness::resp_client::{Reply, RespClient};

fn test_secret(label: &str) -> String {
    format!("{label}-{}-secret", std::process::id())
}

fn resp_addr(server: &TestServer) -> SocketAddr {
    format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address must parse")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_auth_closed_ip_admission_window_refuses_valid_user_with_retryable_error() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION admit_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create admit_kv");

    let legit_pw = test_secret("admit_legit");
    let wrong_pw = test_secret("admit_wrong");
    server
        .create_user("admit_legit", &legit_pw, "readwrite")
        .await;

    let addr = resp_addr(&server);

    // Exhaust the default per-IP failure cap (30/min) quickly using distinct
    // usernames so no per-user cap is hit before the per-IP window closes.
    let mut workers = Vec::new();
    for worker in 0..6 {
        let wrong = wrong_pw.clone();
        workers.push(tokio::spawn(async move {
            let mut client = RespClient::connect(addr).await;
            for step in 0..6 {
                let probe_user = format!("admit_probe_{worker}_{step}");
                let reply = client.cmd(&["AUTH", &probe_user, &wrong]).await;
                assert!(
                    reply.is_error(),
                    "probe AUTH for {probe_user} must fail, got {reply:?}"
                );
            }
        }));
    }
    for handle in workers {
        handle.await.expect("probe worker panicked");
    }

    // A brand-new valid user authenticating from the same loopback IP must now
    // hit the closed admission window with a retryable error rather than
    // WRONGPASS.
    let mut legit_client = RespClient::connect(addr).await;
    let refused = legit_client.cmd(&["AUTH", "admit_legit", &legit_pw]).await;
    assert!(
        matches!(
            &refused,
            Reply::Error(msg)
                if msg.contains("too many login attempts, retry shortly")
                    && !msg.starts_with("WRONGPASS")
        ),
        "expected retryable login rate-limit refusal, got {refused:?}"
    );

    // Session must remain unauthenticated after admission rejection.
    let select = legit_client.cmd(&["SELECT", "admit_kv"]).await;
    assert!(!select.is_error(), "SELECT failed: {select:?}");
    let get = legit_client.cmd(&["GET", "secret"]).await;
    assert!(
        matches!(&get, Reply::Error(msg) if msg.starts_with("NOPERM")),
        "data command after admission refusal must fail with NOPERM, got {get:?}"
    );

    let audit_rows = server
        .query_named_rows("SHOW AUDIT WHERE event_type = 'login_rate_limited' LIMIT 50")
        .await
        .expect("SHOW AUDIT login_rate_limited");
    assert!(
        audit_rows.iter().any(|row| {
            row.get("detail")
                .is_some_and(|d| d.contains("admit_legit") && d.contains("login rate limited"))
        }),
        "expected login_rate_limited audit entry for admit_legit, got {audit_rows:?}"
    );

    server.graceful_shutdown().await;
}
