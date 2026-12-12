// SPDX-License-Identifier: BUSL-1.1

//! Regression for #585: `SELECT * ... AS OF SYSTEM TIME NULL` on a bitemporal
//! `document_strict` collection over the native protocol must return all 5
//! columns (`id`, `note`, `_ts_system`, `_ts_valid_from`, `_ts_valid_until`)
//! matching the 5 values per row across both streaming and folded paths,
//! including multi-core empty-task fan-out and zero-row audit queries, while
//! plain `SELECT *` still returns only the declared user columns.

use std::collections::HashSet;

use nodedb_test_support::native_harness::{do_handshake, send_sql};
use nodedb_types::Value;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{HelloFrame, NativeResponse};
use tokio::net::TcpStream;

use crate::harness::TestServer;

const EXPECTED_AUDIT_COLS: [&str; 5] = [
    "id",
    "note",
    "_ts_system",
    "_ts_valid_from",
    "_ts_valid_until",
];

async fn native_session(server: &TestServer) -> TcpStream {
    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.native_port);
    let (stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    stream
}

async fn exec_native(stream: &mut TcpStream, seq: &mut u64, sql: &str) -> NativeResponse {
    *seq += 1;
    let resp = send_sql(stream, *seq, sql).await;
    assert_eq!(
        resp.status,
        ResponseStatus::Ok,
        "native SQL failed ({sql}): {:?}",
        resp.error
    );
    resp
}

fn assert_audit_columns_and_rows(resp: &NativeResponse, expected_rows: usize, context: &str) {
    let cols = resp
        .columns
        .as_ref()
        .unwrap_or_else(|| panic!("{context}: missing columns in {resp:?}"));
    assert_eq!(
        cols, &EXPECTED_AUDIT_COLS,
        "{context}: audit columns must be declared columns followed by temporal audit columns"
    );
    let rows = resp
        .rows
        .as_ref()
        .unwrap_or_else(|| panic!("{context}: missing rows in {resp:?}"));
    assert_eq!(
        rows.len(),
        expected_rows,
        "{context}: expected {expected_rows} rows, got {rows:?}"
    );
    for row in rows {
        assert_eq!(
            row.len(),
            EXPECTED_AUDIT_COLS.len(),
            "{context}: row width must match column header width, got {row:?}"
        );
        match row[2] {
            Value::Integer(ts) => {
                assert!(ts > 0, "{context}: _ts_system must be positive: {row:?}")
            }
            ref other => panic!("{context}: _ts_system must be Integer, got {other:?}"),
        }
        assert_eq!(
            row[3],
            Value::Integer(i64::MIN),
            "{context}: _ts_valid_from must be unbounded sentinel"
        );
        assert_eq!(
            row[4],
            Value::Integer(i64::MAX),
            "{context}: _ts_valid_until must be unbounded sentinel"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_bitemporal_audit_native_headers_match_row_width() {
    let server = TestServer::start_multicores(4).await;
    let mut stream = native_session(&server).await;
    let mut seq = 0u64;

    exec_native(
        &mut stream,
        &mut seq,
        "CREATE COLLECTION bt_strict_native (id TEXT PRIMARY KEY, note TEXT) \
         WITH (engine='document_strict', bitemporal=true)",
    )
    .await;
    exec_native(
        &mut stream,
        &mut seq,
        "INSERT INTO bt_strict_native (id, note) VALUES ('a', 'v1')",
    )
    .await;
    exec_native(
        &mut stream,
        &mut seq,
        "UPDATE bt_strict_native SET note = 'v2' WHERE id = 'a'",
    )
    .await;
    exec_native(
        &mut stream,
        &mut seq,
        "INSERT INTO bt_strict_native (id, note) VALUES ('b', 'other')",
    )
    .await;

    // 1. Unordered audit query (native streaming path across 4 cores).
    let streamed = exec_native(
        &mut stream,
        &mut seq,
        "SELECT * FROM bt_strict_native AS OF SYSTEM TIME NULL",
    )
    .await;
    assert_audit_columns_and_rows(&streamed, 3, "streamed audit SELECT *");

    // 2. Ordered audit query (native folded path).
    let folded = exec_native(
        &mut stream,
        &mut seq,
        "SELECT * FROM bt_strict_native AS OF SYSTEM TIME NULL ORDER BY _ts_system",
    )
    .await;
    assert_audit_columns_and_rows(&folded, 3, "folded audit SELECT * ORDER BY");

    // 3. Filtered audit query.
    let filtered = exec_native(
        &mut stream,
        &mut seq,
        "SELECT * FROM bt_strict_native AS OF SYSTEM TIME NULL WHERE id = 'a'",
    )
    .await;
    assert_audit_columns_and_rows(&filtered, 2, "filtered audit SELECT * WHERE id = 'a'");
    let filtered_rows = filtered.rows.as_ref().expect("filtered rows");
    let notes: HashSet<&str> = filtered_rows
        .iter()
        .map(|row| {
            assert_eq!(row[0], Value::String("a".to_string()));
            match &row[1] {
                Value::String(s) => s.as_str(),
                other => panic!("expected String note, got {other:?}"),
            }
        })
        .collect();
    assert_eq!(notes, HashSet::from(["v1", "v2"]));

    // 4. Zero-row audit query preserves all 5 columns without error.
    let empty = exec_native(
        &mut stream,
        &mut seq,
        "SELECT * FROM bt_strict_native AS OF SYSTEM TIME NULL WHERE id = 'missing'",
    )
    .await;
    assert_eq!(
        empty.columns.as_deref(),
        Some(EXPECTED_AUDIT_COLS.map(str::to_string).as_slice()),
        "zero-row audit query must preserve all 5 column headers"
    );
    assert!(
        empty.rows.unwrap_or_default().is_empty(),
        "zero-row audit query must return no rows"
    );

    // 5. Plain SELECT * still returns only the 2 declared columns and 2 values per row.
    let plain = exec_native(&mut stream, &mut seq, "SELECT * FROM bt_strict_native").await;
    assert_eq!(
        plain.columns.as_deref(),
        Some(["id".to_string(), "note".to_string()].as_slice()),
        "plain SELECT * must return only declared columns"
    );
    let plain_rows = plain.rows.as_ref().expect("plain rows");
    assert_eq!(
        plain_rows.len(),
        2,
        "plain SELECT * must return 2 live rows"
    );
    for row in plain_rows {
        assert_eq!(
            row.len(),
            2,
            "plain SELECT * row width must match declared columns, got {row:?}"
        );
    }

    server.graceful_shutdown().await;
}
