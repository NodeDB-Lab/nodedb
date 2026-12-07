// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying RESP `KEYS`, `SCAN`, and `DBSIZE` enforce column
//! redaction on declared KV primary keys as well as `"key"`.

use std::net::SocketAddr;

use crate::harness::TestServer;
use crate::harness::resp_client::{self, Reply};

fn test_secret(label: &str) -> String {
    format!("{label}-{}-secret", std::process::id())
}

fn resp_addr(server: &TestServer) -> SocketAddr {
    format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address must parse")
}

fn assert_noperm(reply: &Reply, context: &str) {
    assert!(
        matches!(reply, Reply::Error(msg) if msg.starts_with("NOPERM")),
        "{context}: expected NOPERM error, got {reply:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_scan_and_keys_enforce_redacted_declared_primary_key() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION scan_pk_kv (email TEXT PRIMARY KEY, note TEXT) WITH (engine='kv')")
        .await
        .expect("create scan_pk_kv");
    server
        .exec(
            "INSERT INTO scan_pk_kv (email, note) VALUES \
             ('sec-alice@example.com', 'from-sql'), \
             ('pub-bob@example.com', 'other')",
        )
        .await
        .expect("seed sql rows");

    let reader_pw = test_secret("scan_pk_reader");
    server
        .create_user("scan_pk_reader", &reader_pw, "readwrite")
        .await;

    let mut resp = resp_client::session(
        resp_addr(&server),
        "scan_pk_reader",
        &reader_pw,
        "scan_pk_kv",
    )
    .await;
    let set = resp
        .cmd(&["SET", "sec-carol@example.com", "from-resp"])
        .await;
    assert!(!set.is_error(), "RESP SET failed: {set:?}");

    server
        .exec(
            "CREATE REDACTION POLICY p_scan_pk ON scan_pk_kv FOR ROLE readwrite (email MASK '***')",
        )
        .await
        .expect("create redaction policy");

    // KEYS * masks every entry (both SQL-seeded and RESP-SET rows) under the
    // declared primary-key column rule.
    let keys = resp.cmd(&["KEYS", "*"]).await;
    assert_eq!(
        keys,
        Reply::Array(vec![
            Reply::Bulk(Some("***".to_string())),
            Reply::Bulk(Some("***".to_string())),
            Reply::Bulk(Some("***".to_string())),
        ]),
        "KEYS * must return masked primary keys"
    );

    // SCAN 0 returns cursor "0" and masked keys.
    let scan = resp.cmd(&["SCAN", "0"]).await;
    assert_eq!(
        scan,
        Reply::Array(vec![
            Reply::Bulk(Some("0".to_string())),
            Reply::Array(vec![
                Reply::Bulk(Some("***".to_string())),
                Reply::Bulk(Some("***".to_string())),
                Reply::Bulk(Some("***".to_string())),
            ]),
        ]),
        "SCAN 0 must return masked primary keys"
    );

    // SCAN 0 FILTER on an unredacted column succeeds and masks the key.
    let filtered = resp
        .cmd(&["SCAN", "0", "FILTER", "note", "=", "from-sql"])
        .await;
    assert_eq!(
        filtered,
        Reply::Array(vec![
            Reply::Bulk(Some("0".to_string())),
            Reply::Array(vec![Reply::Bulk(Some("***".to_string()))]),
        ]),
        "SCAN 0 FILTER on unredacted column must mask returned keys"
    );

    // DBSIZE reports total row count without disclosing key bytes.
    let dbsize = resp.cmd(&["DBSIZE"]).await;
    assert_eq!(
        dbsize,
        Reply::Integer(3),
        "DBSIZE must report actual row count"
    );

    // Key-leaking operations are all refused under primary-key redaction.
    assert_noperm(&resp.cmd(&["KEYS", "sec*"]).await, "KEYS sec*");
    assert_noperm(
        &resp.cmd(&["SCAN", "0", "MATCH", "sec*"]).await,
        "SCAN 0 MATCH sec*",
    );
    assert_noperm(
        &resp
            .cmd(&["SCAN", "0", "FILTER", "email", "=", "sec-alice@example.com"])
            .await,
        "SCAN 0 FILTER declared pk",
    );
    assert_noperm(
        &resp
            .cmd(&["SCAN", "0", "FILTER", "key", "=", "sec-alice@example.com"])
            .await,
        "SCAN 0 FILTER key alias",
    );
    assert_noperm(&resp.cmd(&["SCAN", "7"]).await, "SCAN 7 non-zero cursor");

    server.graceful_shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_scan_and_keys_enforce_redacted_literal_key_column() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION scan_raw_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create scan_raw_kv");

    let mut resp = server.resp_session("scan_raw_reader", "scan_raw_kv").await;
    assert!(!resp.cmd(&["SET", "sec-one", "v1"]).await.is_error());
    assert!(!resp.cmd(&["SET", "pub-two", "v2"]).await.is_error());

    server
        .exec(
            "CREATE REDACTION POLICY p_scan_raw ON scan_raw_kv FOR ROLE readwrite (key MASK '***')",
        )
        .await
        .expect("create redaction policy");

    assert_eq!(
        resp.cmd(&["KEYS", "*"]).await,
        Reply::Array(vec![
            Reply::Bulk(Some("***".to_string())),
            Reply::Bulk(Some("***".to_string())),
        ])
    );
    assert_eq!(resp.cmd(&["DBSIZE"]).await, Reply::Integer(2));

    assert_noperm(&resp.cmd(&["KEYS", "sec*"]).await, "KEYS sec* literal key");
    assert_noperm(
        &resp.cmd(&["SCAN", "0", "MATCH", "sec*"]).await,
        "SCAN 0 MATCH sec* literal key",
    );
    assert_noperm(
        &resp
            .cmd(&["SCAN", "0", "FILTER", "key", "=", "sec-one"])
            .await,
        "SCAN 0 FILTER literal key",
    );
    assert_noperm(
        &resp.cmd(&["SCAN", "7"]).await,
        "SCAN 7 non-zero cursor literal key",
    );

    server.graceful_shutdown().await;
}
