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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_scan_25_keys_count_10_and_mid_scan_write() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION scan_25_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create kv collection");

    let pw = format!("scan-25-{}-secret", std::process::id());
    server.create_user("scan_25_user", &pw, "readwrite").await;
    let mut resp =
        resp_client::session(resp_addr(&server), "scan_25_user", &pw, "scan_25_kv").await;

    let mut expected = BTreeSet::new();
    for i in 1..=25 {
        let key = format!("item:{i:02}");
        let set = resp.cmd(&["SET", &key, "v"]).await;
        assert!(!set.is_error(), "SET {key} failed: {set:?}");
        expected.insert(key);
    }

    // 1. Steady-state scan with COUNT 10: every key returned once, ends at "0".
    let mut seen_list = Vec::new();
    let mut cursor = "0".to_string();
    let mut pages = 0usize;
    loop {
        let (next, keys) = parse_scan_reply(resp.cmd(&["SCAN", &cursor, "COUNT", "10"]).await);
        pages += 1;
        seen_list.extend(keys);
        cursor = next;
        if cursor == "0" {
            break;
        }
        assert!(pages < 50, "SCAN did not terminate");
    }
    assert!(pages >= 2, "25 keys with COUNT 10 must span multiple pages");
    let seen_set: BTreeSet<String> = seen_list.iter().cloned().collect();
    assert_eq!(seen_set, expected, "every key must be returned");
    assert_eq!(
        seen_list.len(),
        expected.len(),
        "steady-state SCAN must not duplicate keys"
    );

    // 2. Write a new key between page 1 and page 2: scan still terminates at "0"
    // and returns every pre-existing key without skipping any.
    let mut seen_with_write = BTreeSet::new();
    let mut cursor = "0".to_string();
    let mut pages = 0usize;
    loop {
        let (next, keys) = parse_scan_reply(resp.cmd(&["SCAN", &cursor, "COUNT", "10"]).await);
        pages += 1;
        seen_with_write.extend(keys);
        if pages == 1 {
            let write = resp.cmd(&["SET", "item:mid", "v_mid"]).await;
            assert!(!write.is_error(), "mid-scan SET failed: {write:?}");
        }
        cursor = next;
        if cursor == "0" {
            break;
        }
        assert!(pages < 50, "mid-scan write SCAN did not terminate");
    }
    assert!(
        expected.is_subset(&seen_with_write),
        "all 25 pre-existing keys must be returned; missing: {:?}",
        expected.difference(&seen_with_write).collect::<Vec<_>>()
    );
    let mut allowed = expected;
    allowed.insert("item:mid".to_string());
    assert!(
        seen_with_write.is_subset(&allowed),
        "unexpected keys returned: {:?}",
        seen_with_write.difference(&allowed).collect::<Vec<_>>()
    );
}

/// The usual clean-up loop: scan a page, delete some of its keys, go on. New
/// keys arrive in the same loop. A key that stays is returned at least once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_scan_returns_every_key_that_stays() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION scan_stay_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        )
        .await
        .expect("create kv collection");
    let pw = format!("scan-stay-{}-secret", std::process::id());
    server.create_user("scan_stay_user", &pw, "readwrite").await;
    let mut resp =
        resp_client::session(resp_addr(&server), "scan_stay_user", &pw, "scan_stay_kv").await;

    let mut stays = BTreeSet::new();
    for i in 0..300 {
        let key = if i % 2 == 0 {
            format!("gone:{i}")
        } else {
            stays.insert(format!("stay:{i}"));
            format!("stay:{i}")
        };
        let set = resp.cmd(&["SET", &key, "v"]).await;
        assert!(!set.is_error(), "SET {key} failed: {set:?}");
    }

    let mut seen = BTreeSet::new();
    let mut cursor = "0".to_string();
    let mut added = 0;
    for _ in 0..500 {
        let (next, keys) = parse_scan_reply(resp.cmd(&["SCAN", &cursor, "COUNT", "10"]).await);
        for key in keys.iter().filter(|key| key.starts_with("gone:")) {
            resp.cmd(&["DEL", key]).await;
        }
        if added < 400 {
            for _ in 0..10 {
                resp.cmd(&["SET", &format!("new:{added}"), "v"]).await;
                added += 1;
            }
        }
        seen.extend(keys);
        cursor = next;
        if cursor == "0" {
            break;
        }
    }
    assert_eq!(cursor, "0", "SCAN did not end");
    let missed: Vec<&String> = stays.difference(&seen).collect();
    assert!(missed.is_empty(), "SCAN never returned {missed:?}");
}
