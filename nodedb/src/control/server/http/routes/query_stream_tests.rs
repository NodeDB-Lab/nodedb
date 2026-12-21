use super::*;
use crate::control::server::result_stream::RowBatch;
use crate::control::state::SharedState;
use crate::types::Lsn;

/// A JSON-text array of `n` `{"id": i}` objects. `decode_payload_value`
/// parses a JSON-leading payload as JSON, so this exercises the same
/// array-of-objects → per-line decode path a Data-Plane scan chunk drives.
fn json_object_batch(start: usize, n: usize) -> Vec<u8> {
    let items: Vec<serde_json::Value> = (start..start + n)
        .map(|i| serde_json::json!({ "id": i }))
        .collect();
    serde_json::Value::Array(items).to_string().into_bytes()
}

/// Minimum real shared state: the body reads only `state.redaction`.
fn test_state() -> Arc<SharedState> {
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("query-stream.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 1);
    SharedState::new(dispatcher, wal).expect("construct shared state")
}

fn batch(start: usize, n: usize) -> crate::Result<RowBatch> {
    Ok(RowBatch {
        payload: json_object_batch(start, n),
        watermark_lsn: Lsn::ZERO,
        read_vshards: crate::types::ReadShards::new(),
    })
}

async fn collect_lines(
    stream: impl futures::Stream<Item = Result<Bytes, std::io::Error>>,
) -> Vec<String> {
    futures::pin_mut!(stream);
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("body chunk");
        for line in String::from_utf8_lossy(&chunk).lines() {
            out.push(line.to_string());
        }
    }
    out
}

#[tokio::test]
async fn streams_all_rows_across_batches() {
    // 2500 rows across three batches > the native/pgwire chunk size; assert
    // every row arrives as its own NDJSON line.
    let batches: Vec<crate::Result<RowBatch>> =
        vec![batch(0, 1000), batch(1000, 1000), batch(2000, 500)];
    let stream: ResultStream = Box::pin(futures::stream::iter(batches));
    let lines = collect_lines(ndjson_body_stream(NdjsonBody {
        stream,
        limit: usize::MAX,
        projection: None,
        redaction: None,
        state: test_state(),
        lease_scope: crate::control::lease::QueryLeaseScope::empty(),
        database_id: nodedb_types::DatabaseId::DEFAULT,
        meter_guard: None,
        row_context: crate::data::executor::response_codec::RowContext::Flat,
    }))
    .await;
    assert_eq!(lines.len(), 2500, "all rows must stream as NDJSON lines");
}

#[tokio::test]
async fn global_limit_caps_emitted_rows() {
    let batches: Vec<crate::Result<RowBatch>> = vec![batch(0, 1000), batch(1000, 1000)];
    let stream: ResultStream = Box::pin(futures::stream::iter(batches));
    let lines = collect_lines(ndjson_body_stream(NdjsonBody {
        stream,
        limit: 1500,
        projection: None,
        redaction: None,
        state: test_state(),
        lease_scope: crate::control::lease::QueryLeaseScope::empty(),
        database_id: nodedb_types::DatabaseId::DEFAULT,
        meter_guard: None,
        row_context: crate::data::executor::response_codec::RowContext::Flat,
    }))
    .await;
    assert_eq!(lines.len(), 1500, "global take-N must cap the line count");
}

#[tokio::test]
async fn mid_stream_error_becomes_in_band_error_line() {
    let batches: Vec<crate::Result<RowBatch>> = vec![
        batch(0, 10),
        Err(crate::Error::Dispatch {
            detail: "boom".into(),
        }),
    ];
    let stream: ResultStream = Box::pin(futures::stream::iter(batches));
    let lines = collect_lines(ndjson_body_stream(NdjsonBody {
        stream,
        limit: usize::MAX,
        projection: None,
        redaction: None,
        state: test_state(),
        lease_scope: crate::control::lease::QueryLeaseScope::empty(),
        database_id: nodedb_types::DatabaseId::DEFAULT,
        meter_guard: None,
        row_context: crate::data::executor::response_codec::RowContext::Flat,
    }))
    .await;
    assert_eq!(lines.len(), 11, "10 rows + 1 in-band error line");
    let last: serde_json::Value =
        sonic_rs::from_str(lines.last().expect("error line")).expect("json error line");
    assert!(last.get("error").is_some(), "final line is an error object");
    // `Error::Dispatch` classifies as `ErrorCode::DISPATCH`.
    assert_eq!(
        last["code"], "NDB-9002",
        "the error line carries the public code"
    );
}

/// The streaming metering contract: a client that disconnects mid-stream
/// must be billed for exactly the rows it received, never for the rows a
/// full scan will produce. Polls only 3 of 2000 available rows,
/// then drops the stream without reaching the end of the generator —
/// exactly what happens when axum drops a response body because the
/// connected client went away.
#[tokio::test]
async fn early_client_disconnect_meters_only_rows_actually_sent() {
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::security::request_scope::RequestAuthScope;
    use crate::control::server::shared::metering::PlanMeteringInfo;
    use crate::wal::WalManager;
    use nodedb_physical::physical_plan::KvOp;

    let dir = tempfile::tempdir().expect("create test directory");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("construct shared state");
    std::sync::Arc::get_mut(&mut state)
        .expect("sole owner in test")
        .metering_config
        .enabled = true;

    let identity = AuthenticatedIdentity::new_regular(
        1,
        "stream-user",
        crate::types::TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    let scope = RequestAuthScope::for_database(
        &identity,
        state.auth_stores(),
        crate::types::DatabaseId::DEFAULT,
    )
    .expect("resolve request scope");
    // Collection/engine only matter for attribution, not for this test's
    // assertion — any plan with an extractable collection works.
    let plan = crate::bridge::envelope::PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            crate::types::DatabaseId::DEFAULT,
            "widgets",
        ),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let info = PlanMeteringInfo::extract(&plan);
    let guard = DetachedMeterGuard::new(&state, &scope, &info)
        .expect("metering enabled and collection present");

    let batches: Vec<crate::Result<RowBatch>> = vec![batch(0, 1000), batch(1000, 1000)];
    let stream: ResultStream = Box::pin(futures::stream::iter(batches));
    // The stream (and the guard it owns) must be dropped before draining,
    // which is what a client disconnecting mid-response does. `pin_mut!`
    // shadows the binding with a `Pin<&mut _>`, so `drop`ping that name
    // will only release the borrow and leave the stream — and its
    // pending row count — alive until end of scope. An inner block drops
    // the real value.
    {
        let body = ndjson_body_stream(NdjsonBody {
            stream,
            limit: usize::MAX,
            projection: None,
            redaction: None,
            state: Arc::clone(&state),
            lease_scope: crate::control::lease::QueryLeaseScope::empty(),
            database_id: nodedb_types::DatabaseId::DEFAULT,
            meter_guard: Some(guard),
            row_context: crate::data::executor::response_codec::RowContext::Flat,
        });
        futures::pin_mut!(body);
        for _ in 0..3 {
            body.next()
                .await
                .expect("chunk available")
                .expect("chunk ok");
        }
    }

    let events = state.usage_counter.drain();
    assert_eq!(
        events.len(),
        1,
        "dropping the stream mid-poll still records exactly one event"
    );
    assert_eq!(
        events[0].tokens, 3,
        "billed exactly the 3 rows actually sent to the client, not the 2000 planned"
    );
}
