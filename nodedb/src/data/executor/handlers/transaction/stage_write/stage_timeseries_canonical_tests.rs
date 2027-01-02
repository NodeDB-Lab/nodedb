use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_bridge::buffer::RingBuffer;
use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request};
use crate::control::metrics::SystemMetrics;
use crate::data::executor::handlers::timeseries::{TimeseriesApplyMode, TimeseriesIngestExec};
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::task::{ExecutionTask, TaskState};
use crate::types::{ReadConsistency, RequestId, TraceId, TxnId, VShardId};
use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_types::Surrogate;

fn make_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_request_tx, request_rx) = RingBuffer::channel::<BridgeRequest>(8);
    let (response_tx, _response_rx) = RingBuffer::channel::<BridgeResponse>(8);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            request_rx,
            response_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open CoreLoop");
    (core, dir)
}

/// The canonical `payload` of `metrics`, normalized as a staged
/// statement normalizes it before it stages.
fn canonical_text(core: &CoreLoop, payload: &[u8]) -> String {
    core.normalized_ts_payload(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "metrics",
        payload,
        "ilp-msgpack",
    )
    .expect("normalize canonical ILP")
}

fn coll_key(collection: &str) -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(1), collection.to_owned())
}

fn task() -> ExecutionTask {
    ExecutionTask {
        request: Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan: PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
                payload: Vec::new(),
                format: "ilp-msgpack".into(),
                wal_lsn: None,
                surrogates: Vec::new(),
                provenance: None,
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
            }),
            deadline: std::time::Instant::now() + std::time::Duration::from_secs(1),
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
            admission: Admission::Exempt(ExemptReason::AlreadyOrdered),
        },
        state: TaskState::Running,
        wal_lsn: None,
        resolved_now_ms: None,
        cancel_flag: None,
    }
}

#[test]
fn canonical_ilp_stage_converts_nanoseconds_to_engine_milliseconds() {
    let (mut core, _dir) = make_core();
    let task = task();
    let payload =
        zerompk::to_msgpack_vec(&vec!["metrics value=1i 1700000000000000001".to_string()])
            .expect("canonical ILP payload");
    let txn_id = TxnId::new(80);
    let text = canonical_text(&core, &payload);
    let batch = ParsedTsBatch::parse(&text).expect("parse canonical ILP");

    let response = core.stage_canonical_ilp_rows(
        super::CanonicalIlpStage {
            task: &task,
            tid: 1,
            txn_id,
            collection: "metrics",
            payload: &payload,
            surrogates: &[Surrogate::new(700)],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        },
        &batch,
    );
    assert_ne!(response.status, crate::bridge::envelope::Status::Error);
    let body = core
        .staged_row(txn_id, &coll_key("metrics"), 700)
        .expect("read")
        .expect("staged canonical ILP row");
    let Staged::Put(body) = body else {
        panic!("canonical ILP row must stage as a put");
    };
    let nodedb_types::Value::Object(row) =
        nodedb_types::decode_object(&body).expect("decode staged row")
    else {
        panic!("staged row must be an object");
    };
    assert_eq!(
        row.get("timestamp"),
        Some(&nodedb_types::Value::Integer(1_700_000_000_000)),
        "overlay timestamp must use the engine's millisecond representation"
    );
}

#[test]
fn canonical_ilp_stage_stamps_an_untimed_line_with_the_batch_time() {
    let (mut core, _dir) = make_core();
    core.epoch_system_ms = Some(1_700_000_000_123);
    let task = task();
    let payload = zerompk::to_msgpack_vec(&vec!["metrics value=1i".to_string()])
        .expect("canonical ILP payload");
    let txn_id = TxnId::new(81);
    let text = canonical_text(&core, &payload);
    let batch = ParsedTsBatch::parse(&text).expect("parse canonical ILP");

    let response = core.stage_canonical_ilp_rows(
        super::CanonicalIlpStage {
            task: &task,
            tid: 1,
            txn_id,
            collection: "metrics",
            payload: &payload,
            surrogates: &[Surrogate::new(703)],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        },
        &batch,
    );
    assert_ne!(response.status, crate::bridge::envelope::Status::Error);
    let Some(Staged::Put(body)) = core
        .staged_row(txn_id, &coll_key("metrics"), 703)
        .expect("read")
    else {
        panic!("the untimed canonical ILP row must stage as a put");
    };
    let nodedb_types::Value::Object(row) =
        nodedb_types::decode_object(&body).expect("decode staged row")
    else {
        panic!("staged row must be an object");
    };
    assert_eq!(
        row.get("timestamp"),
        Some(&nodedb_types::Value::Integer(1_700_000_000_123)),
        "an untimed line takes the batch stamp in its staged body"
    );
}

#[test]
fn canonical_ilp_stage_rejects_dictionary_overflow_without_overlay_residue() {
    let (mut core, _dir) = make_core();
    core.ts_tuning.max_tag_cardinality = 1;
    let task = task();
    let txn_id = TxnId::new(82);
    let payload = zerompk::to_msgpack_vec(&vec![
        "metrics,host=a value=1i".to_string(),
        "metrics,host=b value=2i".to_string(),
    ])
    .expect("canonical ILP payload");
    let text = canonical_text(&core, &payload);
    let batch = ParsedTsBatch::parse(&text).expect("parse canonical ILP");

    let response = core.stage_canonical_ilp_rows(
        super::CanonicalIlpStage {
            task: &task,
            tid: 1,
            txn_id,
            collection: "metrics",
            payload: &payload,
            surrogates: &[Surrogate::new(701), Surrogate::new(702)],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        },
        &batch,
    );

    assert_eq!(response.status, crate::bridge::envelope::Status::Error);
    assert!(!core.txn_overlays.contains_key(&txn_id));
}

#[test]
fn canonical_ilp_prevalidation_uses_live_memtable_capacity_baseline() {
    let (mut core, _dir) = make_core();
    let task = task();
    let seed = b"metrics,host=seed value=1i\n";
    let response = core.execute_timeseries_ingest(TimeseriesIngestExec {
        task: &task,
        tid: TenantId::new(1),
        collection: "metrics",
        payload: seed,
        format: "ilp",
        wal_lsn: None,
        provenance: None,
        mode: TimeseriesApplyMode::Immediate,
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: &[],
    });
    assert_ne!(response.status, crate::bridge::envelope::Status::Error);

    let key = coll_key("metrics");
    let memtable = core.columnar_memtables.get(&key).expect("seed memtable");
    let live = memtable.memory_bytes();
    let reconstructed =
        crate::engine::timeseries::columnar_memtable::ColumnarMemtable::from_snapshot(
            memtable.export_snapshot(),
            memtable.config(),
        )
        .expect("reconstruct snapshot")
        .memory_bytes();
    assert!(
        live > reconstructed,
        "test requires live vector spare capacity absent from snapshots"
    );
    core.ts_tuning.memtable_budget_bytes = reconstructed + (live - reconstructed) / 2;

    let parsed = crate::engine::timeseries::ilp::parse_batch("metrics,host=seed value=2i")
        .expect("parse candidate");
    let error = core
        .prevalidate_deferred_ilp_ingest(&task, TenantId::new(1), "metrics", parsed.lines())
        .expect_err("live resident bytes must require a pre-mutation flush");
    assert!(matches!(error, ErrorCode::RejectedPrevalidation { .. }));
}

#[test]
fn canonical_ilp_rollback_restores_prior_overlay_and_removes_new_overlay_gauge() {
    let (mut core, _dir) = make_core();
    let metrics = Arc::new(SystemMetrics::new());
    core.metrics = Some(Arc::clone(&metrics));
    let collection = coll_key("metrics");

    let existing = TxnId::new(81);
    {
        let overlay = core.txn_overlay_mut(existing);
        overlay
            .insert_put(
                collection.clone(),
                1,
                &RowIdentity::from_user_key("1"),
                b"prior".to_vec(),
            )
            .unwrap();
    }
    let prior_marker = core
        .txn_overlays
        .get(&existing)
        .expect("prior overlay")
        .journal_len();
    {
        let overlay = core.txn_overlay_mut(existing);
        overlay
            .insert_put(
                collection.clone(),
                2,
                &RowIdentity::from_user_key("2"),
                b"first-new".to_vec(),
            )
            .unwrap();
        overlay
            .insert_put(
                collection.clone(),
                3,
                &RowIdentity::from_user_key("3"),
                b"second-new".to_vec(),
            )
            .unwrap();
    }
    core.rollback_canonical_ilp_stage(existing, Some(prior_marker))
        .expect("rollback");
    let overlay = core
        .txn_overlays
        .get(&existing)
        .expect("prior overlay retained");
    assert_eq!(
        overlay.get(&collection, 1).unwrap().as_deref(),
        Some(&Staged::Put(b"prior".to_vec()))
    );
    assert_eq!(overlay.get(&collection, 2).unwrap(), None);
    assert_eq!(overlay.get(&collection, 3).unwrap(), None);
    assert_eq!(overlay.journal_len(), prior_marker);
    assert_eq!(metrics.active_txn_overlays.load(Ordering::Relaxed), 1);

    let created = TxnId::new(82);
    {
        let overlay = core.txn_overlay_mut(created);
        overlay
            .insert_put(
                collection.clone(),
                4,
                &RowIdentity::from_user_key("4"),
                b"created-a".to_vec(),
            )
            .unwrap();
        overlay
            .insert_put(
                collection,
                5,
                &RowIdentity::from_user_key("5"),
                b"created-b".to_vec(),
            )
            .unwrap();
    }
    assert_eq!(metrics.active_txn_overlays.load(Ordering::Relaxed), 2);
    core.rollback_canonical_ilp_stage(created, None)
        .expect("rollback");
    assert!(!core.txn_overlays.contains_key(&created));
    assert_eq!(metrics.active_txn_overlays.load(Ordering::Relaxed), 1);
}
