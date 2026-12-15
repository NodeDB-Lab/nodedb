// SPDX-License-Identifier: BUSL-1.1

//! RESP `SET ... NX` and `SET ... XX` decide against the stored key inside
//! the write. Of many concurrent `SET NX` calls on one fresh key, exactly one
//! answers `+OK` and the rest answer nil. `NX` together with `XX` is a syntax
//! error. `XX` on an absent key answers nil and stores nothing.

use std::net::SocketAddr;

use crate::harness::TestServer;
use crate::harness::resp_client::{self, Reply, RespClient};

const COLLECTION: &str = "kvt";
const USER: &str = "setnx_user";
const CONNECTIONS: usize = 12;
const ROUNDS: usize = 4;

async fn setup() -> (TestServer, SocketAddr, String) {
    let server = TestServer::start().await;
    server
        .exec(&format!(
            "CREATE COLLECTION {COLLECTION} (key TEXT PRIMARY KEY) WITH (engine='kv')"
        ))
        .await
        .expect("create kvt");
    let password = format!("{USER}-{}-{}", std::process::id(), server.resp_port);
    server.create_user(USER, &password, "readwrite").await;
    let addr = format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address must parse");
    (server, addr, password)
}

async fn session(addr: SocketAddr, password: &str) -> RespClient {
    resp_client::session(addr, USER, password, COLLECTION).await
}

fn ok() -> Reply {
    Reply::Simple("OK".into())
}

fn nil() -> Reply {
    Reply::Bulk(None)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_nx_on_a_fresh_key_answers_ok_once() {
    let (_server, addr, password) = setup().await;
    let mut resp = session(addr, &password).await;

    assert_eq!(resp.cmd(&["SET", "k", "v1", "NX"]).await, ok());
    assert_eq!(resp.cmd(&["SET", "k", "v2", "NX"]).await, nil());
    assert_eq!(
        resp.cmd(&["GET", "k"]).await,
        Reply::Bulk(Some("v1".into())),
        "the refused NX leaves the first value"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_set_nx_on_one_key_has_one_winner() {
    let (_server, addr, password) = setup().await;

    for round in 0..ROUNDS {
        let key = format!("k{round}");
        let mut workers = Vec::new();
        for worker in 0..CONNECTIONS {
            let key = key.clone();
            let password = password.clone();
            workers.push(tokio::spawn(async move {
                let mut resp = session(addr, &password).await;
                let value = format!("v{worker}");
                resp.cmd(&["SET", &key, &value, "NX"]).await
            }));
        }
        let mut winners = 0;
        for handle in workers {
            let reply = handle.await.expect("SET NX worker panicked");
            if reply == ok() {
                winners += 1;
            } else {
                assert_eq!(reply, nil(), "round {round}: a losing SET NX answers nil");
            }
        }
        assert_eq!(winners, 1, "round {round}: exactly one SET NX wins");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_with_nx_and_xx_is_a_syntax_error() {
    let (_server, addr, password) = setup().await;
    let mut resp = session(addr, &password).await;

    for command in [["SET", "k", "v", "NX", "XX"], ["SET", "k", "v", "xx", "nx"]] {
        let reply = resp.cmd(&command).await;
        assert!(
            matches!(&reply, Reply::Error(msg) if msg.contains("syntax error")),
            "{command:?}: {reply:?}"
        );
    }
    assert_eq!(
        resp.cmd(&["GET", "k"]).await,
        nil(),
        "a refused SET stores nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_xx_writes_only_a_present_key() {
    let (_server, addr, password) = setup().await;
    let mut resp = session(addr, &password).await;

    assert_eq!(resp.cmd(&["SET", "k", "v", "XX"]).await, nil());
    assert_eq!(
        resp.cmd(&["GET", "k"]).await,
        nil(),
        "XX on an absent key leaves it absent"
    );

    assert_eq!(resp.cmd(&["SET", "k", "v1"]).await, ok());
    assert_eq!(resp.cmd(&["SET", "k", "v2", "XX"]).await, ok());
    assert_eq!(
        resp.cmd(&["GET", "k"]).await,
        Reply::Bulk(Some("v2".into())),
        "XX on a present key updates the value"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_nx_with_ex_keeps_a_ttl() {
    let (_server, addr, password) = setup().await;
    let mut resp = session(addr, &password).await;

    assert_eq!(resp.cmd(&["SET", "k", "v", "EX", "100", "NX"]).await, ok());
    match resp.cmd(&["TTL", "k"]).await {
        Reply::Integer(n) => assert!((1..=100).contains(&n), "TTL in 1..=100, got {n}"),
        other => panic!("expected an integer TTL, got {other:?}"),
    }
}
