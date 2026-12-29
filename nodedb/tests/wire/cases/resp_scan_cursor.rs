// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying RESP `SCAN` returns non-zero decimal cursors until the
//! full keyspace is walked and `KEYS` returns all matching keys.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use crate::harness::TestServer;
use crate::harness::resp_client::{self, Reply};

fn resp_addr(server: &TestServer) -> SocketAddr {
    format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address must parse")
}

fn parse_scan_reply(reply: Reply) -> (String, Vec<String>) {
    let Reply::Array(mut parts) = reply else {
        panic!("expected 2-element SCAN array reply, got {reply:?}");
    };
    assert_eq!(parts.len(), 2, "expected [cursor, keys], got {parts:?}");
    let Reply::Bulk(Some(cursor)) = parts.remove(0) else {
        panic!("expected bulk cursor string");
    };
    let Reply::Array(raw_keys) = parts.remove(0) else {
        panic!("expected array of keys");
    };
    let keys = raw_keys
        .into_iter()
        .map(|k| match k {
            Reply::Bulk(Some(s)) => s,
            other => panic!("expected bulk key string, got {other:?}"),
        })
        .collect();
    (cursor, keys)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_scan_pages_full_keyspace_with_decimal_cursors() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION scan_cur_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create kv collection");

    let pw = format!("scan-cur-{}-secret", std::process::id());
    server.create_user("scan_cur_user", &pw, "readwrite").await;
    let mut resp =
        resp_client::session(resp_addr(&server), "scan_cur_user", &pw, "scan_cur_kv").await;

    let mut expected = BTreeSet::new();
    for i in 1..=50 {
        let key = format!("k:{i}");
        let val = format!("v{i}");
        let set = resp.cmd(&["SET", &key, &val]).await;
        assert!(!set.is_error(), "SET {key} failed: {set:?}");
        expected.insert(key);
    }

    // Walk full keyspace with COUNT 7 until cursor returns "0".
    let mut seen = BTreeSet::new();
    let mut cursor = "0".to_string();
    let mut pages = 0usize;
    loop {
        let reply = resp.cmd(&["SCAN", &cursor, "COUNT", "7"]).await;
        let (next, keys) = parse_scan_reply(reply);
        assert!(
            next.bytes().all(|b| b.is_ascii_digit()),
            "cursor must be decimal integer string, got {next:?}"
        );
        pages += 1;
        seen.extend(keys);
        cursor = next;
        if cursor == "0" {
            break;
        }
        assert!(pages < 100, "SCAN did not terminate within 100 pages");
    }
    assert!(pages > 1, "50 keys with COUNT 7 must span multiple pages");
    assert_eq!(seen, expected, "SCAN must visit every key");

    // Walk with MATCH pattern and COUNT 7.
    let mut matched = BTreeSet::new();
    let mut cursor = "0".to_string();
    let mut match_pages = 0usize;
    loop {
        let reply = resp
            .cmd(&["SCAN", &cursor, "MATCH", "k:*", "COUNT", "7"])
            .await;
        let (next, keys) = parse_scan_reply(reply);
        match_pages += 1;
        matched.extend(keys);
        cursor = next;
        if cursor == "0" {
            break;
        }
        assert!(match_pages < 100, "SCAN MATCH did not terminate");
    }
    assert_eq!(
        matched, expected,
        "SCAN MATCH must visit every matching key"
    );

    // COUNT 0 is rejected.
    let zero_count = resp.cmd(&["SCAN", "0", "COUNT", "0"]).await;
    assert!(
        zero_count.is_error(),
        "SCAN COUNT 0 must return an error, got {zero_count:?}"
    );
}
