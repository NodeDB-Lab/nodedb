// SPDX-License-Identifier: BUSL-1.1

//! Every array catch-up ends with an `ArrayCatchupComplete` frame.
//!
//! The frame follows the catch-up's last frame on the session's delivery
//! channel:
//!
//! 1. A catch-up from an HLC past every op sends only the end marker. It
//!    names Origin's current HLC, which is past the requested HLC.
//! 2. A catch-up with ops sends the ops, then the end marker. It names the
//!    highest op HLC sent.
//! 3. A session whose full channel refused a frame recovers in session: once
//!    the channel drains, a catch-up from the array's cursor sends every op,
//!    then the end marker.
//! 4. A session whose channel refused frames of more arrays than it records
//!    has no complete in-session recovery. The session loop closes it.

use std::sync::Arc;

use nodedb::control::array_sync::lag_recovery::catchup_server as shared_catchup_server;
use nodedb::control::array_sync::outbound::{ArrayFrame, MAX_LAGGED_ARRAYS};
use nodedb::control::array_sync::{
    ArrayLagRecovery, ArrayServerScope, LagCollection, OriginCatchupServer,
};
use nodedb::control::state::SharedState;
use nodedb_array::sync::hlc::Hlc;
use nodedb_array::sync::op::{ArrayOp, ArrayOpHeader, ArrayOpKind};
use nodedb_array::sync::op_codec;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_test_support::array_sync::{build_schema_snapshot, hlc, import_schema_snapshot};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::DatabaseId;
use nodedb_types::sync::wire::array::{
    ArrayAdvisoryKind, ArrayAdvisoryRefusedMsg, ArrayCatchupCompleteMsg, ArrayCatchupRequestMsg,
    ArrayDeltaBatchMsg, ArrayRejectReason,
};
use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

/// `import_schema_snapshot` registers the schema in the default database of
/// tenant 0, so the catch-up serves that scope.
const TENANT: u64 = 0;

fn op(array: &str, ms: u64, schema_hlc: Hlc) -> ArrayOp {
    ArrayOp {
        header: ArrayOpHeader {
            array: array.into(),
            hlc: hlc(ms, 1),
            schema_hlc,
            valid_from_ms: 0,
            valid_until_ms: -1,
            system_from_ms: ms as i64,
        },
        kind: ArrayOpKind::Put,
        coord: vec![CoordValue::Int64(ms as i64)],
        attrs: Some(vec![CellValue::Null]),
    }
}

fn catchup_server(shared: &Arc<SharedState>) -> OriginCatchupServer {
    OriginCatchupServer::new(
        ArrayServerScope::new(DatabaseId::DEFAULT, TENANT),
        Arc::clone(&shared.array_sync_op_log),
        Arc::clone(&shared.array_sync_schemas),
        Arc::clone(&shared.array_snapshot_store),
        Arc::clone(&shared.array_delivery),
        Arc::clone(&shared.array_subscriber_cursors),
        Arc::clone(&shared.array_ack_registry),
    )
}

/// Register `array` and append one op per entry of `op_ms`.
fn seed(shared: &Arc<SharedState>, array: &str, op_ms: &[u64]) {
    let (bytes, schema_hlc) = build_schema_snapshot(array);
    import_schema_snapshot(shared, array, &bytes, schema_hlc);
    for ms in op_ms {
        shared
            .array_sync_op_log
            .append_in_database(DatabaseId::DEFAULT, TENANT, &op(array, *ms, schema_hlc))
            .expect("append op");
    }
}

/// Serve a catch-up from `from_hlc` and return every frame it queued.
fn serve(
    shared: &Arc<SharedState>,
    array: &str,
    session_id: &str,
    from_hlc: Hlc,
    request_id: u64,
) -> Vec<SyncFrame> {
    let mut delivery = shared.array_delivery.register(session_id.to_string());
    let request = ArrayCatchupRequestMsg {
        array: array.into(),
        from_hlc_bytes: from_hlc.to_bytes(),
        request_id,
    };
    catchup_server(shared)
        .serve(&request, session_id)
        .expect("serve the catch-up");
    let mut frames = Vec::new();
    while let Ok(frame) = delivery.try_recv() {
        frames.push(SyncFrame::from_bytes(&frame.bytes).expect("queued frame decodes"));
    }
    frames
}

fn complete_of(frame: &SyncFrame) -> ArrayCatchupCompleteMsg {
    assert_eq!(frame.msg_type, SyncMessageType::ArrayCatchupComplete);
    frame.decode_body().expect("catch-up complete decodes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catchup_past_every_op_sends_only_the_end_marker() {
    let server = TestServer::start().await;
    let shared = Arc::clone(&server.shared);
    seed(&shared, "catchup_empty", &[10, 20]);

    let from_hlc = hlc(1_000, 1);
    let frames = serve(
        &shared,
        "catchup_empty",
        "catchup-empty-session",
        from_hlc,
        101,
    );

    assert_eq!(
        frames.len(),
        1,
        "an empty catch-up sends exactly one frame: {:?}",
        frames.iter().map(|f| f.msg_type).collect::<Vec<_>>()
    );
    let complete = complete_of(&frames[0]);
    assert_eq!(complete.array, "catchup_empty");
    assert_eq!(complete.request_id, Some(101));
    let through = Hlc::from_bytes(&complete.through_hlc_bytes);
    assert!(
        through > from_hlc,
        "an empty catch-up names Origin's current HLC, past the requested {from_hlc:?}: {through:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catchup_with_ops_ends_at_the_highest_op_hlc() {
    let server = TestServer::start().await;
    let shared = Arc::clone(&server.shared);
    seed(&shared, "catchup_ops", &[10, 20, 30]);

    let frames = serve(
        &shared,
        "catchup_ops",
        "catchup-ops-session",
        Hlc::ZERO,
        202,
    );

    let (last, ops) = frames.split_last().expect("the catch-up queued frames");
    let mut sent = Vec::new();
    for frame in ops {
        assert_eq!(
            frame.msg_type,
            SyncMessageType::ArrayDeltaBatch,
            "every frame before the end marker is an op batch"
        );
        let batch: ArrayDeltaBatchMsg = frame.decode_body().expect("op batch decodes");
        for payload in &batch.op_payloads {
            sent.push(op_codec::decode_op(payload).expect("op decodes").header.hlc);
        }
    }
    assert_eq!(sent, vec![hlc(10, 1), hlc(20, 1), hlc(30, 1)]);

    let complete = complete_of(last);
    assert_eq!(complete.array, "catchup_ops");
    assert_eq!(complete.request_id, Some(202));
    assert_eq!(
        Hlc::from_bytes(&complete.through_hlc_bytes),
        hlc(30, 1),
        "the end marker names the highest op HLC sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_absent_array_catchup_emits_advisory_refusal_with_request_id() {
    let server = TestServer::start().await;
    let shared = Arc::clone(&server.shared);

    let frames = serve(
        &shared,
        "absent_array",
        "absent-array-session",
        Hlc::ZERO,
        303,
    );

    assert_eq!(
        frames.len(),
        1,
        "an absent-array catch-up sends exactly one advisory refusal frame: {:?}",
        frames.iter().map(|f| f.msg_type).collect::<Vec<_>>()
    );
    assert_eq!(frames[0].msg_type, SyncMessageType::ArrayAdvisoryRefused);
    let refusal: ArrayAdvisoryRefusedMsg =
        frames[0].decode_body().expect("advisory refusal decodes");
    assert_eq!(refusal.array, "absent_array");
    assert_eq!(refusal.request, ArrayAdvisoryKind::CatchupRequest);
    assert_eq!(refusal.reason, ArrayRejectReason::ArrayUnknown);
    assert_eq!(refusal.request_id, Some(303));
}

/// The most frames a fill loop queues before the channel must refuse one.
const FILL_GUARD: usize = 100_000;

/// Queue filler frames of `array` until the channel refuses one.
fn fill(shared: &Arc<SharedState>, session_id: &str, array: &str) {
    for _ in 0..FILL_GUARD {
        if !shared
            .array_delivery
            .enqueue(session_id, ArrayFrame::new(array, vec![0]))
        {
            return;
        }
    }
    panic!("the array channel never refused a frame");
}

fn drain(rx: &mut tokio::sync::mpsc::Receiver<ArrayFrame>) -> Vec<ArrayFrame> {
    let mut frames = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        frames.push(frame);
    }
    frames
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagged_session_recovers_every_op_in_session() {
    let server = TestServer::start().await;
    let shared = Arc::clone(&server.shared);
    seed(&shared, "lagged_array", &[10, 20, 30]);
    let session_id = "lagged-session";
    let scope = ArrayServerScope::new(DatabaseId::DEFAULT, TENANT);
    let mut rx = shared.array_delivery.register(session_id.to_string());

    fill(&shared, session_id, "lagged_array");
    assert!(shared.array_delivery.is_lagged(session_id));
    assert!(
        !shared
            .array_delivery
            .enqueue(session_id, ArrayFrame::new("lagged_array", vec![1])),
        "a lagged session refuses every frame until it recovers"
    );

    // The session loop drains the channel, then collects.
    drain(&mut rx);
    let collector = ArrayLagRecovery::new(
        &shared.array_delivery,
        &shared.array_subscriber_cursors,
        scope,
    );
    let LagCollection::Recover(recoveries) = collector.collect(session_id) else {
        panic!("a refused array is owed a catch-up");
    };
    assert_eq!(recoveries.len(), 1);
    assert_eq!(recoveries[0].array, "lagged_array");
    assert!(
        !shared.array_delivery.is_lagged(session_id),
        "the collected array is released"
    );

    recoveries[0]
        .serve(&shared_catchup_server(&shared, scope), session_id)
        .expect("serve the recovery catch-up");
    let frames: Vec<SyncFrame> = drain(&mut rx)
        .iter()
        .map(|frame| SyncFrame::from_bytes(&frame.bytes).expect("queued frame decodes"))
        .collect();

    let (last, ops) = frames.split_last().expect("the recovery queued frames");
    let mut sent = Vec::new();
    for frame in ops {
        assert_eq!(frame.msg_type, SyncMessageType::ArrayDeltaBatch);
        let batch: ArrayDeltaBatchMsg = frame.decode_body().expect("op batch decodes");
        for payload in &batch.op_payloads {
            sent.push(op_codec::decode_op(payload).expect("op decodes").header.hlc);
        }
    }
    assert_eq!(
        sent,
        vec![hlc(10, 1), hlc(20, 1), hlc(30, 1)],
        "the recovery sends every op the session holds no cursor past"
    );
    let complete = complete_of(last);
    assert_eq!(complete.array, "lagged_array");
    assert_eq!(Hlc::from_bytes(&complete.through_hlc_bytes), hlc(30, 1));
    assert_eq!(complete.request_id, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_lagged_on_too_many_arrays_is_closed() {
    let server = TestServer::start().await;
    let shared = Arc::clone(&server.shared);
    let session_id = "overflowed-session";
    let scope = ArrayServerScope::new(DatabaseId::DEFAULT, TENANT);
    let mut rx = shared.array_delivery.register(session_id.to_string());

    fill(&shared, session_id, "overflow_0");
    for index in 1..=MAX_LAGGED_ARRAYS {
        assert!(
            !shared.array_delivery.enqueue(
                session_id,
                ArrayFrame::new(format!("overflow_{index}"), vec![0])
            ),
            "a lagged session refuses every frame"
        );
    }

    drain(&mut rx);
    let collector = ArrayLagRecovery::new(
        &shared.array_delivery,
        &shared.array_subscriber_cursors,
        scope,
    );
    assert_eq!(
        collector.collect(session_id),
        LagCollection::Overflowed,
        "a session that cannot name every refused array gets the slow-consumer close"
    );
    assert!(
        shared.array_delivery.is_lagged(session_id),
        "an overflowed session never accepts frames again in session"
    );
}
