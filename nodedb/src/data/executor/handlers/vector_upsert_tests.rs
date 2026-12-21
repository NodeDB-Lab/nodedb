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

fn write(
    h: &mut CoreHarness,
    task: &ExecutionTask,
    surrogate: Surrogate,
    vector: &[f32],
    intent: VectorDirectWriteIntent,
) -> Response {
    h.core
        .execute_vector_direct_upsert(VectorDirectUpsertParams {
            task,
            tid: 1,
            collection: "primary_docs",
            field: "emb",
            surrogate,
            vector,
            payload: &[],
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: &[],
            intent,
            on_conflict_updates: &[],
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        })
}

fn index_key() -> (DatabaseId, TenantId, String) {
    CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), 1, "primary_docs", "emb")
}

#[test]
fn direct_upsert_notes_its_write() {
    let mut h = make_core();
    let task = make_task_with_lsn(21);
    let surrogate = Surrogate::new(7);

    let response = write(
        &mut h,
        &task,
        surrogate,
        &[1.0, 2.0],
        VectorDirectWriteIntent::Upsert,
    );
    assert_eq!(response.status, Status::Ok);

    assert_eq!(
        h.core.watermark,
        Lsn::new(21),
        "direct upsert must note its write"
    );
}

#[test]
fn direct_insert_refuses_an_existing_surrogate() {
    let mut h = make_core();
    let task = make_task_with_lsn(1);
    let s = Surrogate::new(3);
    assert_eq!(
        write(
            &mut h,
            &task,
            s,
            &[1.0, 0.0],
            VectorDirectWriteIntent::Insert
        )
        .status,
        Status::Ok
    );
    let dup = write(
        &mut h,
        &task,
        s,
        &[0.0, 1.0],
        VectorDirectWriteIntent::Insert,
    );
    assert_eq!(dup.status, Status::Error);
    assert!(matches!(
        dup.error_code.as_deref(),
        Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
    ));
    let coll = h.core.vector_collections.get(&index_key()).expect("index");
    assert_eq!(
        coll.live_count(),
        1,
        "the refused insert must write nothing"
    );
}

#[test]
fn direct_insert_if_absent_skips_an_existing_surrogate() {
    let mut h = make_core();
    let task = make_task_with_lsn(1);
    let s = Surrogate::new(4);
    write(
        &mut h,
        &task,
        s,
        &[1.0, 0.0],
        VectorDirectWriteIntent::Insert,
    );
    let skip = write(
        &mut h,
        &task,
        s,
        &[0.0, 1.0],
        VectorDirectWriteIntent::InsertIfAbsent,
    );
    assert_eq!(skip.status, Status::Ok);
    let affected = crate::control::server::shared::sql::staging_predicates::extract_affected_count(
        skip.payload.as_bytes(),
    )
    .expect("affected count");
    assert_eq!(affected, 0);
    let coll = h.core.vector_collections.get(&index_key()).expect("index");
    assert_eq!(coll.live_count(), 1);
}

#[test]
fn direct_upsert_replaces_the_node_and_keeps_one_live() {
    let mut h = make_core();
    let task = make_task_with_lsn(1);
    let s = Surrogate::new(5);
    write(
        &mut h,
        &task,
        s,
        &[1.0, 0.0],
        VectorDirectWriteIntent::Insert,
    );
    let first = h
        .core
        .vector_direct_node(&index_key(), s)
        .expect("bound after insert");
    let again = write(
        &mut h,
        &task,
        s,
        &[0.0, 1.0],
        VectorDirectWriteIntent::Upsert,
    );
    assert_eq!(again.status, Status::Ok);
    let coll = h.core.vector_collections.get(&index_key()).expect("index");
    assert_eq!(coll.live_count(), 1, "the old node must be tombstoned");
    assert_ne!(coll.local_for_surrogate(s), Some(first));
}
