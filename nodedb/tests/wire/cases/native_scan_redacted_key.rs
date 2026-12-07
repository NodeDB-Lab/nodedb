// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying native protocol `OpCode::KvScan` masks key aliases and
//! refuses `match_pattern` and non-empty slot/position cursors when `"key"` or
//! the declared primary-key column is redacted.

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::Value;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{NativeResponse, OpCode, TextFields};

use crate::harness::TestServer;

fn assert_authz_refused(resp: &NativeResponse, context: &str) {
    assert_eq!(
        resp.status,
        ResponseStatus::Error,
        "{context}: expected error response, got {resp:?}"
    );
    let err = resp
        .error
        .as_ref()
        .unwrap_or_else(|| panic!("{context}: missing error payload"));
    assert_eq!(
        err.code, "42501",
        "{context}: expected SQLSTATE 42501, got {}: {}",
        err.code, err.message
    );
}

fn assert_column_redacted(resp: &NativeResponse, column_name: &str, expected: &str) {
    let cols = resp
        .columns
        .as_ref()
        .expect("KvScan response must carry columns");
    let rows = resp.rows.as_ref().expect("KvScan response must carry rows");
    let idx = cols
        .iter()
        .position(|c| c == column_name)
        .unwrap_or_else(|| panic!("missing column '{column_name}' in {cols:?}"));
    for row in rows {
        assert_eq!(
            row.get(idx),
            Some(&Value::String(expected.to_string())),
            "column '{column_name}' must be masked in {rows:?}"
        );
    }
}

async fn check_kv_scan_refusals(
    stream: &mut tokio::net::TcpStream,
    seq: &mut u64,
    collection: &str,
) {
    // Non-* match_pattern refused.
    *seq += 1;
    let pattern_resp = send_request(
        stream,
        *seq,
        OpCode::KvScan,
        TextFields {
            collection: Some(collection.to_string()),
            match_pattern: Some("sec*".to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_authz_refused(&pattern_resp, &format!("{collection} match_pattern sec*"));

    // 4-byte slot-index cursor refused.
    *seq += 1;
    let slot_cursor_resp = send_request(
        stream,
        *seq,
        OpCode::KvScan,
        TextFields {
            collection: Some(collection.to_string()),
            cursor: Some(vec![0, 0, 0, 1]),
            ..Default::default()
        },
    )
    .await;
    assert_authz_refused(
        &slot_cursor_resp,
        &format!("{collection} 4-byte slot cursor"),
    );

    // 8-byte position cursor refused.
    *seq += 1;
    let pos_cursor_resp = send_request(
        stream,
        *seq,
        OpCode::KvScan,
        TextFields {
            collection: Some(collection.to_string()),
            cursor: Some(vec![0, 0, 0, 0, 0, 0, 0, 1]),
            ..Default::default()
        },
    )
    .await;
    assert_authz_refused(
        &pos_cursor_resp,
        &format!("{collection} 8-byte position cursor"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_kv_scan_refuses_cursors_and_match_patterns_on_redacted_key() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION nkv_raw (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create nkv_raw");
    server
        .exec(
            "CREATE COLLECTION nkv_declared (email TEXT PRIMARY KEY, note TEXT) WITH (engine='kv')",
        )
        .await
        .expect("create nkv_declared");

    server
        .exec(
            "INSERT INTO nkv_raw (key, value) VALUES \
             ('sec-raw-1', 'val-1'), \
             ('pub-raw-2', 'val-2')",
        )
        .await
        .expect("seed nkv_raw");
    server
        .exec(
            "INSERT INTO nkv_declared (email, note) VALUES \
             ('sec-alice@example.com', 'a'), \
             ('pub-bob@example.com', 'b')",
        )
        .await
        .expect("seed nkv_declared");

    let reader_pw = format!("nkv-reader-{}-pw", std::process::id());
    server
        .create_user("nkv_scan_reader", &reader_pw, "readwrite")
        .await;

    server
        .exec("CREATE REDACTION POLICY p_nkv_raw ON nkv_raw FOR ROLE readwrite (key MASK '***')")
        .await
        .expect("create nkv_raw policy");
    server
        .exec(
            "CREATE REDACTION POLICY p_nkv_decl ON nkv_declared FOR ROLE readwrite \
             (email MASK '***')",
        )
        .await
        .expect("create nkv_declared policy");

    let mut stream = open_trust_session(server.native_port, "nkv_scan_reader").await;
    let mut seq = 1u64;

    // Plain scan with empty cursor / wildcard on literal-key KV succeeds with masked key.
    seq += 1;
    let ok_raw = send_request(
        &mut stream,
        seq,
        OpCode::KvScan,
        TextFields {
            collection: Some("nkv_raw".to_string()),
            match_pattern: Some("*".to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(ok_raw.status, ResponseStatus::Ok, "raw KvScan: {ok_raw:?}");
    assert_eq!(ok_raw.rows.as_ref().map(Vec::len), Some(2));
    assert_column_redacted(&ok_raw, "key", "***");

    // Plain scan on declared-PK KV masks both `email` and its `"key"` alias.
    seq += 1;
    let ok_decl = send_request(
        &mut stream,
        seq,
        OpCode::KvScan,
        TextFields {
            collection: Some("nkv_declared".to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        ok_decl.status,
        ResponseStatus::Ok,
        "declared KvScan: {ok_decl:?}"
    );
    assert_eq!(ok_decl.rows.as_ref().map(Vec::len), Some(2));
    assert_column_redacted(&ok_decl, "email", "***");
    if ok_decl
        .columns
        .as_ref()
        .is_some_and(|cols| cols.iter().any(|c| c == "key"))
    {
        assert_column_redacted(&ok_decl, "key", "***");
    }

    check_kv_scan_refusals(&mut stream, &mut seq, "nkv_raw").await;
    check_kv_scan_refusals(&mut stream, &mut seq, "nkv_declared").await;

    server.graceful_shutdown().await;
}
