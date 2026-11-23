// SPDX-License-Identifier: BUSL-1.1

//! An ingest that skips the SQL planner sets valid time by the planner's
//! rule, or is refused with the planner's error.
//!
//! - `_ts_valid_from` / `_ts_valid_until` take integer milliseconds. A
//!   string, a float or a boolean is refused, naming the column, the
//!   collection and the value kind.
//! - `_ts_valid_until` without `_ts_valid_from` is refused, as an INSERT's is.
//! - Bounds that leave the interval empty are refused.
//! - `_ts_system` is refused: the server stamps it.
//! - A collection without valid time refuses the valid-time columns.
//!
//! The timeseries cases ingest over the native `TimeseriesIngest` opcode and
//! the ILP listener. The columnar cases insert over the native
//! `ColumnarInsert` opcode. An accepted interval reads back through
//! `AS OF VALID TIME`.

use std::time::{Duration, Instant};

use nodedb_test_support::ilp_client;
use nodedb_test_support::native_harness::{do_handshake, send_request};
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{HelloFrame, NativeResponse, OpCode};
use tokio::net::TcpStream;

use crate::harness::TestServer;

/// How long an ILP listener line can take to read back over SQL.
const ARRIVAL_WAIT: Duration = Duration::from_secs(20);

/// The trust-mode user every connection runs as.
const USER: &str = "nodedb";

async fn native_session(server: &TestServer) -> TcpStream {
    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.native_port);
    let (stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    stream
}

async fn exec_all(server: &TestServer, statements: &[String]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Every first-column value `sql` returns, sorted.
async fn sorted(server: &TestServer, sql: &str) -> Vec<String> {
    let mut rows = server
        .query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

/// Ingest the raw ILP `line` into `collection` over the native opcode.
async fn ingest_line(
    stream: &mut TcpStream,
    seq: u64,
    collection: &str,
    line: &str,
) -> NativeResponse {
    send_request(
        stream,
        seq,
        OpCode::TimeseriesIngest,
        TextFields {
            collection: Some(collection.to_string()),
            payload: Some(line.as_bytes().to_vec()),
            format: Some("ilp".to_string()),
            ..Default::default()
        },
    )
    .await
}

/// Insert the JSON array `rows` into `collection` over the native opcode.
async fn insert_columnar(
    stream: &mut TcpStream,
    seq: u64,
    collection: &str,
    rows: &str,
) -> NativeResponse {
    send_request(
        stream,
        seq,
        OpCode::ColumnarInsert,
        TextFields {
            collection: Some(collection.to_string()),
            payload: Some(rows.as_bytes().to_vec()),
            format: Some("json".to_string()),
            ..Default::default()
        },
    )
    .await
}

/// Assert `response` is a refusal whose message holds every one of `needles`.
fn assert_refused(response: &NativeResponse, needles: &[&str], what: &str) {
    assert_eq!(
        response.status,
        ResponseStatus::Error,
        "{what} must be refused: {response:?}"
    );
    let message = response
        .error
        .as_ref()
        .map(|error| error.message.as_str())
        .unwrap_or_default();
    for needle in needles {
        assert!(
            message.contains(needle),
            "{what}: the refusal names '{needle}': {message}"
        );
    }
}

fn assert_ok(response: &NativeResponse, what: &str) {
    assert_ne!(
        response.status,
        ResponseStatus::Error,
        "{what} must succeed: {response:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_timeseries_ingest_refuses_bad_temporal_fields() {
    let server = TestServer::start().await;
    let ts = "vt_ingest_ts";
    exec_all(
        &server,
        &[format!(
            "CREATE COLLECTION {ts} (ts BIGINT TIME_KEY, v FLOAT) \
             WITH (engine='timeseries', bitemporal=true)"
        )],
    )
    .await;
    let mut stream = native_session(&server).await;
    let cases: [(&str, &[&str]); 6] = [
        ("_ts_valid_from=\"soon\"", &["_ts_valid_from", ts, "string"]),
        ("_ts_valid_from=1.5", &["_ts_valid_from", ts, "float"]),
        ("_ts_valid_until=t", &["_ts_valid_until", ts, "boolean"]),
        (
            "_ts_valid_from=5000i,_ts_valid_until=5000i",
            &[ts, "empty interval"],
        ),
        (
            "_ts_valid_until=5000i",
            &["_ts_valid_until", "_ts_valid_from", ts],
        ),
        ("_ts_system=7i", &["_ts_system", ts]),
    ];
    for (seq, (fields, needles)) in (1u64..).zip(cases) {
        let line = format!("{ts} v=1.5,{fields} 1000000000");
        let response = ingest_line(&mut stream, seq, ts, &line).await;
        assert_refused(&response, needles, &line);
    }
    assert!(
        sorted(&server, &format!("SELECT v FROM {ts}"))
            .await
            .is_empty(),
        "no refused line stored a row"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timeseries_without_valid_time_refuses_the_columns() {
    let server = TestServer::start().await;
    let ts = "vt_ingest_ts_plain";
    exec_all(
        &server,
        &[format!(
            "CREATE COLLECTION {ts} (ts BIGINT TIME_KEY, v FLOAT) WITH (engine='timeseries')"
        )],
    )
    .await;
    let mut stream = native_session(&server).await;
    let line = format!("{ts} v=1.5,_ts_valid_from=1000i 1000000000");
    let response = ingest_line(&mut stream, 1, ts, &line).await;
    assert_refused(&response, &["_ts_valid_from", ts, "bitemporal"], &line);
}

/// A refused ILP listener line stores nothing. A line with integer bounds
/// lands, and `AS OF VALID TIME` reads it only inside its interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ilp_listener_stores_integer_bounds_and_drops_a_string_bound() {
    let server = TestServer::start().await;
    let ts = "vt_ingest_ilp";
    exec_all(
        &server,
        &[format!(
            "CREATE COLLECTION {ts} (ts BIGINT TIME_KEY, v FLOAT) \
             WITH (engine='timeseries', bitemporal=true)"
        )],
    )
    .await;
    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.ilp_port);

    let mut refused = ilp_client::connect_trust(addr, USER).await;
    ilp_client::send_line(
        &mut refused,
        &format!("{ts} v=9.5,_ts_valid_from=\"soon\" 1000000000"),
    )
    .await;
    drop(refused);

    let mut accepted = ilp_client::connect_trust(addr, USER).await;
    ilp_client::send_line(
        &mut accepted,
        &format!("{ts} v=1.5,_ts_valid_from=1000i,_ts_valid_until=2000i 2000000000"),
    )
    .await;
    let deadline = Instant::now() + ARRIVAL_WAIT;
    while sorted(&server, &format!("SELECT v FROM {ts}")).await != ["1.5"] {
        assert!(
            Instant::now() < deadline,
            "the accepted ILP line never read back alone within {ARRIVAL_WAIT:?}: {:?}",
            sorted(&server, &format!("SELECT v FROM {ts}")).await
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    drop(accepted);

    assert_eq!(
        sorted(
            &server,
            &format!("SELECT v FROM {ts} AS OF VALID TIME 1500")
        )
        .await,
        ["1.5"],
        "the row is valid inside its interval"
    );
    assert!(
        sorted(
            &server,
            &format!("SELECT v FROM {ts} AS OF VALID TIME 2500")
        )
        .await
        .is_empty(),
        "the row is not valid past its end"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_columnar_insert_refuses_bad_temporal_cells() {
    let server = TestServer::start().await;
    let col = "vt_ingest_col";
    // The SQL row creates the engine with the catalog schema, so no native
    // row below decides it.
    exec_all(
        &server,
        &[
            format!(
                "CREATE COLLECTION {col} (id BIGINT PRIMARY KEY, v BIGINT) \
                 WITH (engine='columnar', bitemporal=true)"
            ),
            format!("INSERT INTO {col} (id, v) VALUES (0, 0)"),
        ],
    )
    .await;
    let mut stream = native_session(&server).await;
    let cases: [(&str, &[&str]); 5] = [
        (
            r#""_ts_valid_from":"soon""#,
            &["_ts_valid_from", col, "string"],
        ),
        (r#""_ts_valid_from":1.5"#, &["_ts_valid_from", col, "float"]),
        (
            r#""_ts_valid_from":5,"_ts_valid_until":5"#,
            &[col, "empty interval"],
        ),
        (
            r#""_ts_valid_until":5"#,
            &["_ts_valid_until", "_ts_valid_from", col],
        ),
        (r#""_ts_system":7"#, &["_ts_system", col]),
    ];
    for (seq, (cells, needles)) in (1u64..).zip(cases) {
        let rows = format!(r#"[{{"id":1,"v":1,{cells}}}]"#);
        let response = insert_columnar(&mut stream, seq, col, &rows).await;
        assert_refused(&response, needles, &rows);
    }
    assert_eq!(
        sorted(&server, &format!("SELECT id FROM {col}")).await,
        ["0"],
        "no refused row was stored"
    );

    let rows = r#"[{"id":1,"v":1,"_ts_valid_from":1000,"_ts_valid_until":2000}]"#;
    assert_ok(&insert_columnar(&mut stream, 10, col, rows).await, rows);
    assert_eq!(
        sorted(
            &server,
            &format!("SELECT id FROM {col} AS OF VALID TIME 1500")
        )
        .await,
        ["0", "1"],
        "row 1 is valid inside its interval"
    );
    assert_eq!(
        sorted(
            &server,
            &format!("SELECT id FROM {col} AS OF VALID TIME 2500")
        )
        .await,
        ["0"],
        "row 1 is not valid past its end"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columnar_collection_without_valid_time_refuses_the_columns() {
    let server = TestServer::start().await;
    let col = "vt_ingest_col_plain";
    exec_all(
        &server,
        &[
            format!(
                "CREATE COLLECTION {col} (id BIGINT PRIMARY KEY, v BIGINT) \
                 WITH (engine='columnar')"
            ),
            format!("INSERT INTO {col} (id, v) VALUES (0, 0)"),
        ],
    )
    .await;
    let mut stream = native_session(&server).await;
    let rows = r#"[{"id":1,"v":1,"_ts_valid_from":1000}]"#;
    let response = insert_columnar(&mut stream, 1, col, rows).await;
    assert_refused(&response, &["_ts_valid_from", col, "bitemporal"], rows);
}
