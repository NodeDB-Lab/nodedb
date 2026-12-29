// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying RESP `EXPIRE`, `PEXPIRE`, and `PERSIST` return integer
//! `0` for absent keys (and `PERSIST` returns `0` for live keys without a TTL).

use std::net::SocketAddr;

use crate::harness::TestServer;
use crate::harness::resp_client::{self, Reply};

fn resp_addr(server: &TestServer) -> SocketAddr {
    format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address must parse")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_expire_pexpire_persist_return_zero_on_absent_and_no_ttl_keys() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ttl_zero_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create kv collection");

    let pw = format!("ttl-zero-{}-secret", std::process::id());
    server.create_user("ttl_zero_user", &pw, "readwrite").await;
    let mut resp =
        resp_client::session(resp_addr(&server), "ttl_zero_user", &pw, "ttl_zero_kv").await;

    assert_eq!(
        resp.cmd(&["EXPIRE", "missing", "60"]).await,
        Reply::Integer(0)
    );
    assert_eq!(
        resp.cmd(&["PEXPIRE", "missing", "60000"]).await,
        Reply::Integer(0)
    );
    assert_eq!(resp.cmd(&["PERSIST", "missing"]).await, Reply::Integer(0));

    let set = resp.cmd(&["SET", "live_key", "v"]).await;
    assert!(!set.is_error(), "SET failed: {set:?}");

    // Live key without a TTL: PERSIST returns 0.
    assert_eq!(resp.cmd(&["PERSIST", "live_key"]).await, Reply::Integer(0));

    // EXPIRE sets TTL -> 1; PERSIST removes it -> 1; second PERSIST -> 0.
    assert_eq!(
        resp.cmd(&["EXPIRE", "live_key", "60"]).await,
        Reply::Integer(1)
    );
    assert_eq!(resp.cmd(&["PERSIST", "live_key"]).await, Reply::Integer(1));
    assert_eq!(resp.cmd(&["PERSIST", "live_key"]).await, Reply::Integer(0));
}
