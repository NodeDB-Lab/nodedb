use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{Lsn, ReadConsistency, RequestId, TraceId, VShardId};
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

/// The funnel cancels the batch's record on a dimension refusal, so the
/// refusal must leave no vector of the batch behind.
#[test]
fn a_wrong_dimension_late_in_the_batch_inserts_no_vector() {
    let mut h = make_core();
    let task = make_task_with_lsn(12);
    let vectors = vec![vec![1.0, 2.0], vec![3.0, 4.0, 5.0]];
    let surrogates = vec![Surrogate::new(1), Surrogate::new(2)];

    let response = h
        .core
        .execute_vector_batch_insert(&task, 1, "docs", &vectors, 2, &surrogates);

    assert_eq!(response.status, Status::Error);
    let key = CoreLoop::vector_index_key(0, 1, "docs", "");
    assert_eq!(
        h.core.vector_collections.get(&key).map_or(0, |c| c.len()),
        0,
        "the vector before the bad one is not inserted"
    );
}

/// Every vector of a batch carries its own bound surrogate: a batch short
/// of surrogates, or carrying `Surrogate::ZERO`, is refused whole.
#[test]
fn a_batch_without_a_bound_surrogate_per_vector_inserts_no_vector() {
    let mut h = make_core();
    let task = make_task_with_lsn(13);
    let vectors = vec![vec![1.0, 2.0], vec![3.0, 4.0]];
    for surrogates in [
        vec![Surrogate::new(1)],
        vec![Surrogate::new(1), Surrogate::ZERO],
    ] {
        let response =
            h.core
                .execute_vector_batch_insert(&task, 1, "docs", &vectors, 2, &surrogates);
        assert!(matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::RejectedPrevalidation { .. })
        ));
    }
    let key = CoreLoop::vector_index_key(0, 1, "docs", "");
    assert_eq!(
        h.core.vector_collections.get(&key).map_or(0, |c| c.len()),
        0,
        "no vector of a refused batch is inserted"
    );
}

#[test]
fn vector_delete_notes_its_write() {
    let mut h = make_core();
    // Insert directly against the engine (bypassing the insert handler)
    // so the only write note under test is the delete's.
    let surrogate = Surrogate::new(500);
    let vector_id = {
        let coll = h
            .core
            .get_or_create_vector_index(0, 1, "docs", 2, "")
            .expect("create index");
        coll.insert_with_surrogate(vec![1.0, 2.0], surrogate)
            .unwrap()
    };
    // The internal node id must differ from the surrogate for this test
    // to actually distinguish the two key spaces.
    assert_ne!(vector_id, surrogate.as_u32());

    let task = make_task_with_lsn(51);
    let response = h.core.execute_vector_delete(&task, 1, "docs", vector_id);
    assert_eq!(response.status, Status::Ok);

    assert_eq!(
        h.core.watermark,
        Lsn::new(51),
        "vector delete must note its write"
    );
}

/// A zero-width batch creates no index, so a real vector still defines the width.
#[test]
fn a_zero_width_batch_creates_no_index() {
    let mut h = make_core();
    let task = make_task_with_lsn(14);
    let refused = h.core.execute_vector_batch_insert(
        &task,
        1,
        "docs",
        &[Vec::new()],
        0,
        &[Surrogate::new(60)],
    );
    assert_eq!(refused.status, Status::Error);
    assert!(h.core.vector_collections.is_empty());
    let stored = h.core.execute_vector_batch_insert(
        &task,
        1,
        "docs",
        &[vec![1.0, 2.0]],
        2,
        &[Surrogate::new(61)],
    );
    assert_eq!(stored.status, Status::Ok);
}
