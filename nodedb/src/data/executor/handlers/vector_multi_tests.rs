use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TenantId, TraceId, VShardId};
use nodedb_bridge::buffer::RingBuffer;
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

/// A task carrying `wal_lsn` so `note_surrogate_write` (gated on
/// `task.wal_lsn().is_some()`) actually fires, mirroring a live write
/// dispatched with an allocated WAL LSN.
fn make_task_with_lsn(lsn: u64) -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Vector(nodedb_physical::physical_plan::VectorOp::Search {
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
fn multi_vector_insert_notes_its_write() {
    let mut h = make_core();
    let task = make_task_with_lsn(31);
    let document_surrogate = Surrogate::new(9);

    let response = h.core.execute_multi_vector_insert(MultiVectorInsertParams {
        task: &task,
        tid: 1,
        collection: "chunks",
        field_name: "emb",
        document_surrogate,
        vectors_flat: &[1.0, 2.0, 3.0, 4.0],
        count: 2,
        dim: 2,
    });
    assert_eq!(response.status, Status::Ok);

    assert_eq!(
        h.core.watermark,
        Lsn::new(31),
        "multi-vector insert must note its write"
    );
}

/// The restore re-issue deletes a multi-vector document, then inserts its
/// full set. The delete answers Ok when nothing exists, and a repeated
/// delete-then-insert leaves the set once.
#[test]
fn delete_then_insert_is_idempotent_and_keeps_every_vector() {
    let mut h = make_core();
    let task = make_task_with_lsn(40);
    let document_surrogate = Surrogate::new(11);
    let vectors = [1.0, 0.0, 0.0, 1.0, 0.5, 0.5];

    let absent = h
        .core
        .execute_multi_vector_delete(&task, 1, "chunks", "emb", document_surrogate);
    assert_eq!(absent.status, Status::Ok, "deleting nothing answers Ok");

    for _ in 0..2 {
        let deleted =
            h.core
                .execute_multi_vector_delete(&task, 1, "chunks", "emb", document_surrogate);
        assert_eq!(deleted.status, Status::Ok);
        let inserted = h.core.execute_multi_vector_insert(MultiVectorInsertParams {
            task: &task,
            tid: 1,
            collection: "chunks",
            field_name: "emb",
            document_surrogate,
            vectors_flat: &vectors,
            count: 3,
            dim: 2,
        });
        assert_eq!(inserted.status, Status::Ok);
    }

    let index_key = CoreLoop::vector_index_key(0, 1, "chunks", "emb");
    let live = h
        .core
        .vector_collections
        .get(&index_key)
        .map(|coll| coll.live_count());
    assert_eq!(live, Some(3), "the document keeps all three vectors, once");
}

/// A row count and a width whose product wraps to the length of the data are
/// refused.
#[test]
fn a_multi_vector_size_that_overflows_is_refused() {
    let mut h = make_core();
    let task = make_task_with_lsn(50);
    let response = h.core.execute_multi_vector_insert(MultiVectorInsertParams {
        task: &task,
        tid: 1,
        collection: "chunks",
        field_name: "emb",
        document_surrogate: Surrogate::new(12),
        vectors_flat: &[],
        count: usize::MAX / 2 + 1,
        dim: 2,
    });
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::DataException { .. })
        ),
        "{:?}",
        response.error_code
    );
}
