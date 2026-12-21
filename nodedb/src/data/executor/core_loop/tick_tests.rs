use std::time::{Duration, Instant};

use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_physical::physical_plan::{DocumentOp, MetaOp};
use nodedb_types::{QualifiedCollection, Surrogate, SurrogateBitmap};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

fn make_core() -> (
    CoreLoop,
    Producer<BridgeRequest>,
    Consumer<BridgeResponse>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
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
    .unwrap();
    (core, req_tx, resp_rx, dir)
}

fn make_request(plan: PhysicalPlan) -> Request {
    Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan,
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
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: crate::bridge::envelope::Admission::Admitted,
    }
}

#[test]
fn empty_tick_processes_nothing() {
    let (mut core, _, _, _dir) = make_core();
    assert_eq!(core.tick(), 0);
}

#[test]
fn an_expired_task_answers_that_it_never_started() {
    let (mut core, mut req_tx, mut resp_rx, _dir) = make_core();
    req_tx
        .try_push(BridgeRequest::unfloored(Request {
            deadline: Instant::now() - Duration::from_secs(1),
            ..make_request(PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
                document_id: "y".into(),
                surrogate: None,
                pk_bytes: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_at_ms: None,
                include_version: false,
            }))
        }))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Error);
    assert_eq!(
        resp.inner.error_code.as_deref(),
        Some(&ErrorCode::ExpiredBeforeExecution)
    );
}

#[test]
fn the_tick_does_not_poll_build_completions_while_an_install_is_fenced() {
    let (mut core, _, _, _dir) = make_core();
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "gone:emb".to_string(),
    );
    core.vector_builds.codec_attempts.insert((key, 0), 1);

    core.arm_install_fence(std::collections::BTreeSet::new());
    core.tick();
    assert_eq!(
        core.vector_builds.codec_attempts.len(),
        1,
        "the poll that prunes the attempts does not run"
    );

    core.release_install_fence();
    core.tick();
    assert!(
        core.vector_builds.codec_attempts.is_empty(),
        "the released tick polls"
    );
}

#[test]
fn the_tick_does_not_cut_over_a_rebuild_while_an_install_is_fenced() {
    use crate::data::executor::handlers::control::reindex::pending::{
        PendingBuild, PendingReindex, RebuildTarget,
    };
    let (mut core, _, _, _dir) = make_core();
    let (tx, rx) = std::sync::mpsc::channel();
    core.maintenance.pending_reindex.push(PendingReindex {
        target: RebuildTarget {
            database_id: DatabaseId::DEFAULT,
            tenant_id: TenantId::new(1),
            collection: "x".into(),
        },
        build: PendingBuild::Csr { token: 1, rx },
    });
    drop(tx);

    core.arm_install_fence(std::collections::BTreeSet::new());
    core.tick();
    assert_eq!(
        core.maintenance.pending_reindex.len(),
        1,
        "a finished rebuild waits for the release"
    );

    core.release_install_fence();
    core.tick();
    assert!(core.maintenance.pending_reindex.is_empty());
}

#[test]
fn a_fail_stopped_core_refuses_every_queued_request() {
    let (mut core, mut req_tx, mut resp_rx, _dir) = make_core();
    core.fail_stop_core(
        crate::data::executor::core_loop::fail_stop::FailStopCause::RollbackFailed,
        "undo entry 0: restore failed",
    );
    for _ in 0..2 {
        req_tx
            .try_push(BridgeRequest::unfloored(make_request(
                PhysicalPlan::Document(DocumentOp::PointGet {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
                    document_id: "y".into(),
                    surrogate: None,
                    pk_bytes: Vec::new(),
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                    valid_at_ms: None,
                    include_version: false,
                }),
            )))
            .expect("queue request");
    }

    assert_eq!(core.tick(), 2);
    for _ in 0..2 {
        let resp = resp_rx.try_pop().expect("refusal");
        assert_eq!(resp.inner.status, Status::Error);
        assert!(
            matches!(
                resp.inner.error_code.as_deref(),
                Some(ErrorCode::CoreFailStopped { .. })
            ),
            "{:?}",
            resp.inner.error_code
        );
    }
}

#[test]
fn watermark_in_response() {
    let (mut core, mut req_tx, mut resp_rx, _dir) = make_core();
    core.advance_watermark(Lsn::new(99));
    core.sparse
        .put(
            0,
            1,
            "x",
            &nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(999)),
            b"data",
            core.bitemporal_ordinal(),
        )
        .unwrap();
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
                document_id: "y".into(),
                surrogate: None,
                pk_bytes: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_at_ms: None,
                include_version: false,
            }),
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.watermark_lsn, Lsn::new(99));
}

#[test]
fn cancel_removes_pending_task() {
    let (mut core, mut req_tx, _resp_rx, _dir) = make_core();
    req_tx
        .try_push(BridgeRequest::unfloored(Request {
            request_id: RequestId::new(10),
            deadline: Instant::now() + Duration::from_secs(60),
            ..make_request(PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
                document_id: "y".into(),
                surrogate: None,
                pk_bytes: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_at_ms: None,
                include_version: false,
            }))
        }))
        .unwrap();
    core.drain_requests();
    assert_eq!(core.pending_count(), 1);

    req_tx
        .try_push(BridgeRequest::unfloored(Request {
            request_id: RequestId::new(99),
            priority: Priority::Critical,
            consistency: ReadConsistency::Eventual,
            ..make_request(PhysicalPlan::Meta(MetaOp::Cancel {
                target_request_id: RequestId::new(10),
            }))
        }))
        .unwrap();
    // Cancel runs at Critical priority and is drained before the Normal-priority
    // target. The cancel removes id=10 from the queue, so only the Cancel itself
    // is processed in this tick (no response is emitted for the cancelled task).
    assert_eq!(core.tick(), 1);
    assert_eq!(core.pending_count(), 0);
}

#[test]
fn point_put_stores_schemaless_docs_as_native_tagged_objects() {
    let (mut core, mut req_tx, mut resp_rx, _dir) = make_core();

    let mut obj = std::collections::HashMap::new();
    obj.insert(
        "user_id".to_string(),
        nodedb_types::Value::String("u1".into()),
    );
    obj.insert(
        "item".to_string(),
        nodedb_types::Value::String("book".into()),
    );
    let tagged = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(obj)).unwrap();

    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
                document_id: "o1".into(),
                value: tagged,
                surrogate: nodedb_types::Surrogate::new(1),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_time: Default::default(),
                expected_version: None,
            }),
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Ok);

    // The handler hex-encodes the surrogate to compute the substrate
    // row key.
    let stored = core
        .sparse
        .get(
            0,
            1,
            "orders",
            &nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(1)),
        )
        .unwrap()
        .unwrap();
    let view = nodedb_types::object_msgpack::ObjectView::new(&stored).unwrap();
    assert_eq!(
        view.format(),
        nodedb_types::object_msgpack::ObjectFormat::Native
    );
    assert_eq!(
        view.get("user_id").unwrap(),
        Some(nodedb_types::Value::String("u1".into()))
    );
    assert_eq!(
        view.get("item").unwrap(),
        Some(nodedb_types::Value::String("book".into()))
    );
    assert_eq!(view.fields().count(), 2);
}

#[test]
fn scan_with_prefilter_returns_only_bitmap_members() {
    let (mut core, mut req_tx, mut resp_rx, _dir) = make_core();

    // Insert three documents with surrogates 1, 2, and 3.
    let surrogates: &[(u32, &str)] = &[(1, "alpha"), (2, "beta"), (3, "gamma")];
    for (sur_val, name) in surrogates {
        let mut obj = std::collections::HashMap::new();
        obj.insert(
            "name".to_string(),
            nodedb_types::Value::String((*name).into()),
        );
        let bytes = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(obj)).unwrap();
        req_tx
            .try_push(BridgeRequest::unfloored(make_request(
                PhysicalPlan::Document(DocumentOp::PointPut {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "things"),
                    document_id: format!("doc_{sur_val}"),
                    value: bytes,
                    surrogate: Surrogate::new(*sur_val),
                    pk_bytes: Vec::new(),
                    returning: None,
                    rls_filters: Vec::new(),
                    resolved_sum_targets: Vec::new(),
                    rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    valid_time: Default::default(),
                    expected_version: None,
                }),
            )))
            .unwrap();
        core.tick();
        let _ = resp_rx.try_pop().unwrap();
    }

    // Build a prefilter containing only surrogates 1 and 3 (not 2).
    let prefilter = SurrogateBitmap::from_iter([Surrogate::new(1), Surrogate::new(3)]);

    // Issue a scan with the prefilter.
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Document(DocumentOp::Scan {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "things"),
                limit: 100,
                offset: 0,
                sort_keys: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                distinct: false,
                projection: Vec::new(),
                computed_columns: Vec::new(),
                window_functions: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_at_ms: None,
                prefilter: Some(prefilter),
            }),
        )))
        .unwrap();
    core.tick();

    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Ok, "scan should succeed");

    // Decode the response payload: array of {id, data} maps.
    // Use msgpack_scan to iterate the outer array and extract each row's "id" field.
    let payload = resp.inner.payload.to_vec();
    let (count, mut pos) = nodedb_query::msgpack_scan::array_header(&payload, 0)
        .expect("payload should be a msgpack array");

    assert_eq!(count, 2, "expected exactly 2 rows after prefilter");

    let mut returned_ids = std::collections::HashSet::new();
    for _ in 0..count {
        // Each element is a 2-entry fixmap {"id": "...", "data": ...}.
        if let Some((id_start, _)) = nodedb_query::msgpack_scan::extract_field(&payload, pos, "id")
            && let Some(id_str) = nodedb_query::msgpack_scan::read_str(&payload, id_start)
        {
            returned_ids.insert(id_str.to_string());
        }
        pos = nodedb_query::msgpack_scan::skip_value(&payload, pos)
            .expect("should be able to skip map entry");
    }

    assert!(
        returned_ids.contains("00000001"),
        "surrogate 1 should be in results"
    );
    assert!(
        returned_ids.contains("00000003"),
        "surrogate 3 should be in results"
    );
    assert!(
        !returned_ids.contains("00000002"),
        "surrogate 2 (not in prefilter) must not appear"
    );
}
