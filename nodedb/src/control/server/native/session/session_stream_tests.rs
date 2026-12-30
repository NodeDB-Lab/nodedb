use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::control::server::payload_merge::encode_msgpack_array;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::result_stream::{ResultStream, RowBatch};
use crate::control::state::SharedState;
use crate::types::Lsn;
use crate::wal::WalManager;
use nodedb_types::protocol::{FRAME_HEADER_LEN, ResponseStatus};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Minimum real shared state: the streaming emitter reads only
/// `state.redaction` from it.
fn shared_state() -> Arc<SharedState> {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("session-stream.wal"))
            .expect("test WAL"),
    );
    let (dispatcher, _) = Dispatcher::new(1, 1);
    SharedState::new(dispatcher, wal).expect("test shared state")
}

/// A JSON-text array of `n` `{"id": i}` objects — `decode_payload_value`
/// parses JSON-leading bytes as JSON, exercising the array → rows decode.
fn json_batch(start: usize, n: usize) -> Vec<u8> {
    let items: Vec<serde_json::Value> = (start..start + n)
        .map(|i| serde_json::json!({ "id": i }))
        .collect();
    serde_json::Value::Array(items).to_string().into_bytes()
}

fn batch(start: usize, n: usize) -> crate::Result<RowBatch> {
    Ok(RowBatch {
        payload: json_batch(start, n),
        watermark_lsn: Lsn::ZERO,
        read_vshards: crate::types::ReadShards::new(),
    })
}

/// A standalone msgpack array (non-JSON-leading) of `n` empty rows — used to
/// keep the `encode_msgpack_array` import exercised and to assert the
/// msgpack decode path also yields rows.
fn msgpack_empty_batch(n: usize) -> Vec<u8> {
    let rows: Vec<Vec<u8>> = (0..n).map(|_| vec![0x80u8]).collect(); // fixmap(0) == {}
    encode_msgpack_array(&rows)
}

async fn read_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut len_buf = [0u8; FRAME_HEADER_LEN];
    if stream.read_exact(&mut len_buf).await.is_err() {
        return None;
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.ok()?;
    Some(payload)
}

/// Drive `emit_sql_stream` over a loopback TCP pair and reassemble every
/// frame on the client side, returning the decoded responses.
async fn run_emit(batches: Vec<crate::Result<RowBatch>>, limit: usize) -> Vec<NativeResponse> {
    run_emit_with_redaction(batches, limit, shared_state(), None).await
}

/// Drive `emit_sql_stream` over a loopback TCP pair against a given
/// shared state and redaction resolution.
async fn run_emit_with_redaction(
    batches: Vec<crate::Result<RowBatch>>,
    limit: usize,
    state: Arc<SharedState>,
    redaction: Option<QueryRedaction>,
) -> Vec<NativeResponse> {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.expect("accept");
        let mut conn = ConnStream::plain(sock);
        let stream: ResultStream = Box::pin(futures::stream::iter(batches));
        let sql_stream = SqlStream {
            seq: 7,
            limit,
            stream,
            projection: None,
            redaction,
            lease_scope: None,
            row_context: RowContext::Flat,
        };
        emit_sql_stream(
            &mut conn,
            sql_stream,
            FrameFormat::MessagePack,
            state.as_ref(),
            crate::types::DatabaseId::DEFAULT,
            None,
        )
        .await
        .expect("emit");
        // Keep the connection open until the client has drained all frames.
        conn.shutdown().await.ok();
    });

    let mut client = TcpStream::connect(addr).await.expect("connect");
    let mut frames = Vec::new();
    while let Some(payload) = read_frame(&mut client).await {
        let resp: NativeResponse = zerompk::from_msgpack(&payload).expect("decode frame");
        frames.push(resp);
    }
    server.await.expect("server task");
    frames
}

#[tokio::test]
async fn streams_all_rows_across_partial_frames() {
    // 2500 rows over three batches > the chunk size; every row must arrive
    // across Partial frames terminated by one Ok frame.
    let frames = run_emit(
        vec![batch(0, 1000), batch(1000, 1000), batch(2000, 500)],
        usize::MAX,
    )
    .await;

    let total: usize = frames
        .iter()
        .filter_map(|f| f.rows.as_ref())
        .map(|r| r.len())
        .sum();
    assert_eq!(total, 2500, "all rows must arrive across frames");

    // Columns ride the first row-bearing frame only.
    assert!(frames[0].columns.is_some(), "first frame carries columns");
    for f in &frames[1..] {
        assert!(f.columns.is_none(), "only the first frame carries columns");
    }
    // All but the last frame are Partial; the last is the terminal Ok.
    let last = frames.len() - 1;
    for (i, f) in frames.iter().enumerate() {
        if i < last {
            assert_eq!(
                f.status,
                ResponseStatus::Partial,
                "frame {i} must be Partial"
            );
        } else {
            assert_eq!(f.status, ResponseStatus::Ok, "terminal frame must be Ok");
            assert_eq!(
                f.rows_affected,
                Some(2500),
                "terminal carries total emitted"
            );
        }
        assert_eq!(f.seq, 7, "seq echoes on every frame");
    }
}

#[tokio::test]
async fn global_limit_truncates_total() {
    let frames = run_emit(vec![batch(0, 1000), batch(1000, 1000)], 1500).await;
    let total: usize = frames
        .iter()
        .filter_map(|f| f.rows.as_ref())
        .map(|r| r.len())
        .sum();
    assert_eq!(total, 1500, "global take-N caps the total rows emitted");
}

#[tokio::test]
async fn msgpack_payload_rows_are_emitted() {
    let frames = run_emit(
        vec![Ok(RowBatch {
            payload: msgpack_empty_batch(3),
            watermark_lsn: Lsn::ZERO,
            read_vshards: crate::types::ReadShards::new(),
        })],
        usize::MAX,
    )
    .await;
    let total: usize = frames
        .iter()
        .filter_map(|f| f.rows.as_ref())
        .map(|r| r.len())
        .sum();
    assert_eq!(total, 3, "msgpack-array payloads decode to rows too");
}

#[tokio::test]
async fn mid_stream_error_yields_terminal_error_frame() {
    let frames = run_emit(
        vec![
            batch(0, 10),
            Err(crate::Error::Dispatch {
                detail: "boom".into(),
            }),
        ],
        usize::MAX,
    )
    .await;
    // 10 rows on a Partial frame, then a terminal Error frame (no Ok).
    let last = frames.last().expect("at least one frame");
    assert_eq!(
        last.status,
        ResponseStatus::Error,
        "stream error → Error frame"
    );
    assert!(last.error.is_some(), "Error frame carries an error payload");
}

#[tokio::test]
async fn mid_stream_decode_error_yields_terminal_error_frame() {
    use std::sync::atomic::Ordering;

    let state = shared_state();
    let counters = state
        .database_metrics
        .ensure_database(crate::types::DatabaseId::DEFAULT);
    // `[7, {"a": [99, 1]}]` inside a msgpack array: valid msgpack overall,
    // corrupt native row tag `99` so `decode_batch_to_columns_rows` fails.
    let corrupt_native_row = vec![0x92u8, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    let corrupt_batch = Ok(RowBatch {
        payload: encode_msgpack_array(&[corrupt_native_row]),
        watermark_lsn: Lsn::ZERO,
        read_vshards: crate::types::ReadShards::new(),
    });

    let frames =
        run_emit_with_redaction(vec![batch(0, 5), corrupt_batch], usize::MAX, state, None).await;

    assert_eq!(frames.len(), 2, "one Partial frame plus terminal Error");
    assert_eq!(frames[0].status, ResponseStatus::Partial);
    assert_eq!(frames[0].rows.as_ref().map(Vec::len), Some(5));
    assert_eq!(frames[1].status, ResponseStatus::Error);
    assert!(
        frames[1].error.is_some(),
        "decode error emits an in-band Error frame"
    );
    assert_eq!(
        counters.errors_total.load(Ordering::Relaxed),
        1,
        "database error metric records the mid-stream decode failure"
    );
}

/// Redaction must be applied to EVERY streamed batch, the first included:
/// a batch shipped before the policy took effect is a leak that no later
/// batch can undo.
#[tokio::test]
async fn redaction_applies_to_every_streamed_batch() {
    let state = shared_state();
    state.redaction.create_policy(RedactionPolicy {
        name: "mask_id".into(),
        tenant_id: 1,
        collection: "docs".into(),
        display_collection: "docs".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: "id".into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    let redaction = QueryRedaction::new(
        crate::types::TenantId::new(1),
        vec!["support".to_string()],
        vec![(String::new(), "docs".to_string())],
    );

    let frames = run_emit_with_redaction(
        vec![batch(0, 3), batch(3, 3)],
        usize::MAX,
        state,
        Some(redaction),
    )
    .await;

    let cells: Vec<&Value> = frames
        .iter()
        .filter_map(|f| f.rows.as_ref())
        .flatten()
        .flatten()
        .collect();
    assert_eq!(cells.len(), 6, "every row must arrive");
    for cell in cells {
        assert_eq!(
            cell,
            &Value::String("***".into()),
            "every batch, including the first, must be redacted"
        );
    }
}

#[tokio::test]
async fn empty_result_emits_single_terminal_ok() {
    let frames = run_emit(Vec::new(), usize::MAX).await;
    assert_eq!(frames.len(), 1, "empty result emits exactly one frame");
    assert_eq!(frames[0].status, ResponseStatus::Ok, "terminal Ok");
    assert_eq!(frames[0].rows_affected, Some(0), "zero rows emitted");
}

#[tokio::test]
async fn empty_stream_with_projection_preserves_columns_in_terminal_frame() {
    use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
    use crate::control::server::response_shape::types::DdlColType;

    let schema = OutputSchema {
        columns: vec![
            OutputColumn {
                lookup_key: "id".to_string(),
                display_name: "id".to_string(),
                ty: DdlColType::Int8,
            },
            OutputColumn {
                lookup_key: "name".to_string(),
                display_name: "name".to_string(),
                ty: DdlColType::Text,
            },
        ],
        is_star: false,
        star: Default::default(),
        declared_key: None,
        cp_computed: Vec::new(),
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accept = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.expect("accept");
        let mut conn = ConnStream::Plain(sock);
        let sql_stream = SqlStream {
            seq: 42,
            limit: usize::MAX,
            stream: Box::pin(futures::stream::empty()),
            projection: Some(schema),
            redaction: None,
            lease_scope: None,
            row_context: RowContext::ScanEnvelope,
        };
        emit_sql_stream(
            &mut conn,
            sql_stream,
            FrameFormat::MessagePack,
            &shared_state(),
            crate::types::DatabaseId::DEFAULT,
            None,
        )
        .await
        .expect("emit");
    });

    let mut client = TcpStream::connect(addr).await.expect("connect");
    let mut len_buf = [0u8; FRAME_HEADER_LEN];
    client.read_exact(&mut len_buf).await.expect("frame header");
    let len = u32::from_be_bytes([len_buf[0], len_buf[1], len_buf[2], len_buf[3]]) as usize;
    let mut body = vec![0u8; len];
    client.read_exact(&mut body).await.expect("frame body");
    accept.await.expect("join");

    let decoded: NativeResponse = zerompk::from_msgpack(&body[..]).expect("decode");
    assert_eq!(decoded.status, ResponseStatus::Ok);
    assert_eq!(
        decoded.columns,
        Some(vec!["id".to_string(), "name".to_string()])
    );
    assert_eq!(decoded.rows, Some(Vec::new()));
    assert_eq!(decoded.rows_affected, Some(0));
}

#[tokio::test]
async fn empty_batch_header_is_replaced_by_wider_data_batch() {
    use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
    use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};
    use crate::control::server::response_shape::types::DdlColType;

    let schema = OutputSchema {
        columns: vec![
            OutputColumn {
                lookup_key: "id".to_string(),
                display_name: "id".to_string(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                lookup_key: "note".to_string(),
                display_name: "note".to_string(),
                ty: DdlColType::Text,
            },
        ],
        is_star: true,
        star: StarLayout {
            expanded: true,
            spans: vec![StarSpan {
                columns: 0..2,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
        declared_key: None,
        cp_computed: Vec::new(),
    };

    let empty_batch = Ok(RowBatch {
        payload: b"[]".to_vec(),
        watermark_lsn: Lsn::ZERO,
        read_vshards: crate::types::ReadShards::new(),
    });
    let data_batch = Ok(RowBatch {
        payload: serde_json::json!([{
            "id": "a",
            "note": "v1",
            "_ts_system": 100,
            "_ts_valid_from": -1,
            "_ts_valid_until": 1
        }])
        .to_string()
        .into_bytes(),
        watermark_lsn: Lsn::ZERO,
        read_vshards: crate::types::ReadShards::new(),
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accept = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.expect("accept");
        let mut conn = ConnStream::plain(sock);
        let sql_stream = SqlStream {
            seq: 9,
            limit: usize::MAX,
            stream: Box::pin(futures::stream::iter(vec![empty_batch, data_batch])),
            projection: Some(schema),
            redaction: None,
            lease_scope: None,
            row_context: RowContext::Flat,
        };
        emit_sql_stream(
            &mut conn,
            sql_stream,
            FrameFormat::MessagePack,
            &shared_state(),
            crate::types::DatabaseId::DEFAULT,
            None,
        )
        .await
        .expect("emit");
        conn.shutdown().await.ok();
    });

    let mut client = TcpStream::connect(addr).await.expect("connect");
    let mut frames = Vec::new();
    while let Some(payload) = read_frame(&mut client).await {
        let resp: NativeResponse = zerompk::from_msgpack(&payload).expect("decode frame");
        frames.push(resp);
    }
    accept.await.expect("join");

    assert_eq!(frames.len(), 2, "one Partial frame plus terminal Ok");
    assert_eq!(
        frames[0].columns,
        Some(vec![
            "id".to_string(),
            "note".to_string(),
            "_ts_system".to_string(),
            "_ts_valid_from".to_string(),
            "_ts_valid_until".to_string(),
        ])
    );
    let rows = frames[0].rows.as_ref().expect("data frame carries rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 5);
}
