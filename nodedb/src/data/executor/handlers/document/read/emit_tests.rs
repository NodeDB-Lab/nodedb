use std::time::{Duration, Instant};

use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};

use super::*;
use crate::bridge::dispatch::BridgeRequest;
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

/// A core whose response ring holds `ring` frames, and the ring's reader.
struct Harness {
    core: CoreLoop,
    responses: Consumer<BridgeResponse>,
    _requests: Producer<BridgeRequest>,
    _dir: tempfile::TempDir,
}

fn harness(ring: usize) -> Harness {
    let dir = tempfile::tempdir().expect("tempdir");
    let (requests, request_rx) = RingBuffer::channel::<BridgeRequest>(8);
    let (response_tx, responses) = RingBuffer::channel::<BridgeResponse>(ring);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            request_rx,
            response_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    Harness {
        core,
        responses,
        _requests: requests,
        _dir: dir,
    }
}

fn task() -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Meta(MetaOp::Compact),
        deadline: Instant::now() + Duration::from_secs(30),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

/// `n` document rows, each the msgpack map `{"k": i}`.
fn rows(n: u8) -> Vec<(String, Vec<u8>)> {
    (0..n)
        .map(|i| (format!("d{i}"), vec![0x81, 0xa1, b'k', i]))
        .collect()
}

/// A stream of four one-row chunks pushes three partial frames and ends
/// in a terminal frame that carries the last chunk.
#[test]
fn a_streamed_scan_ends_in_a_terminal_frame() {
    let mut h = harness(8);
    let last = h.core.send_document_rows_raw(&task(), &rows(4), 1);
    assert!(!last.partial);
    assert_eq!(last.status, Status::Ok, "{:?}", last.error_code);
    let mut partials = 0;
    while let Ok(frame) = h.responses.try_pop() {
        assert!(frame.inner.partial);
        partials += 1;
    }
    assert_eq!(partials, 3);
}

/// A chunk the full response ring refuses ends the stream in a terminal
/// error frame, never a short success.
#[test]
fn a_refused_chunk_ends_the_stream_in_a_terminal_error() {
    let mut h = harness(2);
    let last = h.core.send_document_rows_raw(&task(), &rows(4), 1);
    assert!(!last.partial);
    assert_eq!(last.status, Status::Error);
    assert_eq!(
        last.error_code.as_deref(),
        Some(&ErrorCode::ResourcesExhausted)
    );
}

/// An inline plan's caller reads one response: every row, and no partial
/// frame on the ring.
#[test]
fn an_inline_plan_answers_in_one_response() {
    let mut h = harness(8);
    h.core.run_mode.inline = true;
    let answer = h.core.send_document_rows_raw(&task(), &rows(4), 1);
    assert!(!answer.partial);
    assert_eq!(answer.status, Status::Ok, "{:?}", answer.error_code);
    let (count, _) =
        nodedb_query::msgpack_scan::array_header(answer.payload.as_ref(), 0).expect("a row array");
    assert_eq!(count, 4);
    assert!(h.responses.try_pop().is_err());
}
