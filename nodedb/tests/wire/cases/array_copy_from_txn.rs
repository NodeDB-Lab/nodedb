// SPDX-License-Identifier: BUSL-1.1

//! Transaction lifecycle and atomic rollback across all array bulk-load paths:
//! `COPY <array> FROM STDIN` (`CopyFail` abort and abrupt disconnect reclaim),
//! `COPY <array> FROM '<path>.csv'`, and native `ArrayPutBatch`.

use std::io::Write;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::SinkExt;
use nodedb_test_support::native_harness::{do_handshake, send_request};
use nodedb_types::Value;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{ArrayCellWrite, ArrayPutBatch, HelloFrame, OpCode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::harness::TestServer;

const SIDE: u64 = 256;

fn single_tile_array(name: &str) -> String {
    format!(
        "CREATE ARRAY {name} \
         DIMS (y INT64 [0..255], x INT64 [0..255]) \
         ATTRS (b1 FLOAT64, b2 FLOAT64, b3 FLOAT64) \
         TILE_EXTENTS (256, 256)"
    )
}

fn scene_csv(rows: u64) -> String {
    let mut csv = String::with_capacity(rows as usize * 36);
    for i in 0..rows {
        let (y, x) = (i / SIDE, i % SIDE);
        let b = (y * SIDE + x) as f64 + 0.5;
        csv.push_str(&format!("{y},{x},{b},{b},{b}\n"));
    }
    csv
}

async fn cell_count(server: &TestServer, name: &str, attr: &str) -> u64 {
    let rows = server
        .query_named_rows(&format!(
            "SELECT * FROM ARRAY_AGG('{name}', '{attr}', 'count')"
        ))
        .await
        .unwrap_or_else(|e| panic!("ARRAY_AGG {name}: {e}"));
    let Some(text) = rows.first().and_then(|row| row.get("result")) else {
        return 0;
    };
    if text.is_empty() {
        return 0;
    }
    text.parse::<f64>()
        .unwrap_or_else(|_| panic!("count '{text}' is not a number")) as u64
}

async fn fetch_metric(http_port: u16, name: &str) -> u64 {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", http_port))
        .await
        .expect("connect to /metrics");
    let req = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(req).await.expect("write metrics request");
    let mut body = String::new();
    stream
        .read_to_string(&mut body)
        .await
        .expect("read metrics response");
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(name)
            && rest.starts_with(' ')
            && let Ok(v) = rest.trim().parse::<u64>()
        {
            return v;
        }
    }
    panic!("metric {name} not found in /metrics response: {body}");
}

async fn poll_overlays(http_port: u16, deadline: Duration, pred: impl Fn(u64) -> bool) -> u64 {
    let start = Instant::now();
    loop {
        let value = fetch_metric(http_port, "nodedb_active_txn_overlays").await;
        if pred(value) || start.elapsed() >= deadline {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// 40,000 rows (`wire_bound = 168 B` each = `6.72 MiB > 4 MiB` chunk cap) on
/// a single tile ensure chunk 1 dispatches to `ArrayTxnOverlay` before the
/// remaining rows are sent or aborted.
const PAST_ONE_CHUNK_ROWS: u64 = 40_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_from_stdin_copy_fail_leaves_zero_rows_and_no_leaked_overlay() {
    let server = TestServer::start().await;
    let baseline = fetch_metric(server.http_port, "nodedb_active_txn_overlays").await;
    assert_eq!(baseline, 0, "gauge starts at zero");

    server
        .exec(&single_tile_array("scene_copy_fail"))
        .await
        .expect("CREATE ARRAY scene_copy_fail");

    let sink = server
        .client
        .copy_in::<_, Bytes>("COPY scene_copy_fail FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("open COPY FROM STDIN");
    let mut sink = Box::pin(sink);
    let data = scene_csv(PAST_ONE_CHUNK_ROWS);
    for part in data.as_bytes().chunks(512 * 1024) {
        sink.as_mut()
            .send(Bytes::copy_from_slice(part))
            .await
            .expect("send CopyData chunk");
    }
    sink.as_mut().flush().await.expect("flush CopyData");

    let staged = poll_overlays(server.http_port, Duration::from_secs(5), |v| v > baseline).await;
    assert!(
        staged > baseline,
        "chunk 1 must stage an implicit overlay before finish: got {staged}"
    );

    // Dropping an unfinished CopyInSink sends CopyFail + Sync over the wire.
    drop(sink);

    let after_fail =
        poll_overlays(server.http_port, Duration::from_secs(5), |v| v == baseline).await;
    assert_eq!(
        after_fail, baseline,
        "CopyFail must roll back the implicit overlay: still {after_fail}"
    );
    assert_eq!(
        cell_count(&server, "scene_copy_fail", "b1").await,
        0,
        "CopyFail leaves zero rows visible and the connection healthy"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_from_stdin_disconnect_reclaims_implicit_overlay() {
    let server = TestServer::start().await;
    let baseline = fetch_metric(server.http_port, "nodedb_active_txn_overlays").await;
    assert_eq!(baseline, 0, "gauge starts at zero");

    server
        .exec(&single_tile_array("scene_disconnect"))
        .await
        .expect("CREATE ARRAY scene_disconnect");

    let conn_str = format!(
        "host=127.0.0.1 port={} user=nodedb dbname=default",
        server.pg_port
    );
    let (client, connection) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
        .await
        .expect("owned pgwire connection");
    let conn_handle = tokio::spawn(async move {
        let _ = connection.await;
    });

    let sink = client
        .copy_in::<_, Bytes>("COPY scene_disconnect FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("open COPY FROM STDIN");
    let mut sink = Box::pin(sink);
    let data = scene_csv(PAST_ONE_CHUNK_ROWS);
    for part in data.as_bytes().chunks(512 * 1024) {
        sink.as_mut()
            .send(Bytes::copy_from_slice(part))
            .await
            .expect("send CopyData chunk");
    }
    sink.as_mut().flush().await.expect("flush CopyData");

    let staged = poll_overlays(server.http_port, Duration::from_secs(5), |v| v > baseline).await;
    assert!(
        staged > baseline,
        "chunk 1 must stage an implicit overlay before disconnect: got {staged}"
    );

    // Abort the connection task before dropping `sink` so EOF hits the server
    // instead of CopyFail, exercising `ArrayCopyState::cancel` -> `OwnedSystemTxn::drop`.
    conn_handle.abort();
    let _ = conn_handle.await;
    drop(sink);
    drop(client);

    let after_teardown =
        poll_overlays(server.http_port, Duration::from_secs(5), |v| v == baseline).await;
    assert_eq!(
        after_teardown, baseline,
        "abrupt disconnect during COPY must reclaim the implicit overlay"
    );
    assert_eq!(cell_count(&server, "scene_disconnect", "b1").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn array_put_batch_bad_cell_in_later_chunk_commits_zero_cells() {
    let server = TestServer::start().await;
    server
        .exec("CREATE ARRAY batch_bad DIMS (y INT64 [0..100000]) ATTRS (v FLOAT64) TILE_EXTENTS (100000)")
        .await
        .expect("CREATE ARRAY batch_bad");

    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.native_port);
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");

    // `wire_bound` = 96 B/cell, so 43,691 cells fill the 4 MiB chunk 1; row
    // 50,000 lands in chunk 2 with a type error.
    let total = 50_000usize;
    let mut cells: Vec<ArrayCellWrite> = (0..total as i64)
        .map(|y| ArrayCellWrite {
            coords: vec![Value::Integer(y)],
            attrs: vec![Value::Float(1.5)],
        })
        .collect();
    cells[total - 1].attrs[0] = Value::String("bad".into());

    let batch = ArrayPutBatch::from_cells(&cells).expect("build ArrayPutBatch");
    let fields = TextFields {
        collection: Some("batch_bad".to_string()),
        payload: Some(zerompk::to_msgpack_vec(&batch).expect("encode batch")),
        ..TextFields::default()
    };
    let resp = send_request(&mut stream, 1, OpCode::ArrayPutBatch, fields).await;
    assert_eq!(resp.status, ResponseStatus::Error, "{resp:?}");
    let err = resp.error.expect("error payload");
    assert_eq!(err.code, "22P02", "{err:?}");
    assert!(err.message.contains("batch row 50000"), "{err:?}");
    assert!(err.message.ends_with("(0 rows committed)"), "{err:?}");

    assert_eq!(
        cell_count(&server, "batch_bad", "v").await,
        0,
        "chunk 1 must roll back when a cell in chunk 2 fails"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_from_csv_file_bad_row_past_chunk_1_rolls_back_all_rows() {
    let server = TestServer::start().await;
    server
        .exec(&single_tile_array("file_bad"))
        .await
        .expect("CREATE ARRAY file_bad");

    let mut lines: Vec<String> = scene_csv(35_000).lines().map(str::to_string).collect();
    lines[33_999] = "132,207,1.5,not-a-number,2.5".to_string();
    let mut file = tempfile::Builder::new()
        .suffix(".csv")
        .tempfile()
        .expect("temp csv");
    file.write_all(lines.join("\n").as_bytes())
        .expect("write csv");
    file.flush().expect("flush csv");
    let path = file.path().to_string_lossy();

    let err = server
        .exec(&format!(
            "COPY file_bad FROM '{path}' WITH (FORMAT csv, HEADER false)"
        ))
        .await
        .expect_err("bad row in chunk 2 must fail COPY");
    assert!(err.contains("row 34000"), "{err}");
    assert!(err.contains("(0 rows committed)"), "{err}");
    assert!(err.contains("SQLSTATE 22P02"), "{err}");

    assert_eq!(
        cell_count(&server, "file_bad", "b1").await,
        0,
        "chunk 1 from CSV file must roll back atomically"
    );
}
