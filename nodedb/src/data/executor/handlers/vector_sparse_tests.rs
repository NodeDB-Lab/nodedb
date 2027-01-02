use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TenantId, TraceId, VShardId};
use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::VectorOp;
use std::time::{Duration, Instant};

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

/// A task carrying `wal_lsn` so `note_collection_write` (gated on
/// `task.wal_lsn().is_some()`) actually fires, mirroring a live write
/// dispatched with an allocated WAL LSN.
fn make_task_with_lsn(lsn: u64) -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Vector(VectorOp::Search {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            query_vector: Vec::new(),
            top_k: Some(0),
            ef_search: 0,
            metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: None,
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: Some(Lsn::new(lsn)),
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

#[test]
fn sparse_insert_notes_its_write() {
    let mut h = make_core();
    let task = make_task_with_lsn(41);

    let response = h.core.execute_sparse_insert(
        &task,
        1,
        "sparse_docs",
        "vec",
        "doc-1",
        &[(3, 0.5), (7, 1.5)],
    );
    assert_eq!(response.status, Status::Ok);

    assert_eq!(
        h.core.watermark,
        Lsn::new(41),
        "sparse insert must note its write"
    );
}

#[test]
fn sparse_search_aborts_on_expired_deadline() {
    let h = make_core();
    let mut task = make_task_with_lsn(42);
    task.request.deadline = Instant::now() - Duration::from_secs(1);

    let response = h.core.execute_sparse_search(
        &task,
        1,
        SparseSearchParams {
            collection: "sparse_docs",
            field_name: "vec",
            query_entries: &[(3, 1.0)],
            top_k: Some(5),
            filters: &[],
            rls_filters: &[],
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    );
    assert_eq!(response.status, Status::Error);
    assert!(matches!(
        response.error_code.as_deref(),
        Some(ErrorCode::DeadlineExceeded)
    ));
}
