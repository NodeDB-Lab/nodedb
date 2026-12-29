use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request};
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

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

fn scan(collection: &str, filters: Vec<u8>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        limit: 100,
        offset: 0,
        sort_keys: Vec::new(),
        filters,
        rls_filters: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    })
}

fn task_for(plan: PhysicalPlan) -> ExecutionTask {
    ExecutionTask::new(Request {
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
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

/// A sub-plan that fails is an error, never an empty bitmap that would
/// silently answer with zero rows.
#[test]
fn a_failing_sub_plan_is_an_error() {
    let mut harness = make_core();
    let sub_plan = scan("cells", vec![0xc1]);
    let task = task_for(sub_plan.clone());
    let result = run_bitmap_subplan(&mut harness.core, &task, &sub_plan);
    assert!(
        matches!(result, Err(crate::Error::DataPlane(_))),
        "expected the sub-plan error, got {result:?}"
    );
}

/// A sub-plan with no rows yields an empty bitmap, and the probe scan it
/// builds admits no row.
#[test]
fn an_empty_sub_plan_admits_no_row() {
    let mut harness = make_core();
    let sub_plan = scan("cells", Vec::new());
    let task = task_for(sub_plan.clone());
    let bitmap = run_bitmap_subplan(&mut harness.core, &task, &sub_plan)
        .expect("bitmap")
        .expect("hex ids");
    assert!(bitmap.is_empty());
    match prefiltered_scan_plan(DatabaseId::DEFAULT, "cells", bitmap).unwrap() {
        PhysicalPlan::Document(DocumentOp::Scan {
            prefilter, limit, ..
        }) => {
            assert!(prefilter.is_some_and(|bm| bm.is_empty()));
            assert_eq!(limit, usize::MAX, "the side scan carries no row limit");
        }
        other => panic!("expected a prefiltered scan, got {other:?}"),
    }
}

/// A columnar `id` that reads as a storage key names no surrogate: the bitmap
/// holds the one the columnar engine stores the row under.
#[test]
fn a_columnar_scan_bitmap_holds_the_stored_surrogates() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

    let mut harness = make_core();
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .expect("schema");
    let mut engine = nodedb_columnar::MutationEngine::new("col".to_string(), schema);
    engine
        .insert_with_surrogate(
            &[nodedb_types::Value::String("00000001".to_string())],
            nodedb_types::Surrogate::new(7),
            1,
        )
        .expect("insert");
    harness.core.columnar_engines.insert(
        (DatabaseId::DEFAULT, TenantId::new(1), "col".to_string()),
        engine,
    );
    let sub_plan = PhysicalPlan::Columnar(ColumnarOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "col"),
        projection: Vec::new(),
        limit: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        sort_keys: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
        computed_columns: Vec::new(),
    });
    assert_only_surrogate_7(&mut harness, sub_plan);
}

fn kv_scan(system_time: nodedb_types::SystemTimeScope) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
        cursor: Vec::new(),
        count: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time,
        sync_envelopes: false,
        include_cursor: false,
    })
}

/// A KV key that reads as a storage key names no surrogate: the bitmap holds
/// the one the KV engine stores the row under.
#[test]
fn a_kv_scan_bitmap_holds_the_stored_surrogates() {
    let mut harness = make_core();
    let value =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "id": "00000002" })).expect("encode");
    harness
        .core
        .kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "kv",
            key: b"00000001",
            value: &value,
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: nodedb_types::Surrogate::new(7),
        })
        .expect("put");
    let sub_plan = kv_scan(nodedb_types::SystemTimeScope::Current);
    assert_only_surrogate_7(&mut harness, sub_plan);
}

fn assert_only_surrogate_7(harness: &mut CoreHarness, sub_plan: PhysicalPlan) {
    let task = task_for(sub_plan.clone());
    let bitmap = run_bitmap_subplan(&mut harness.core, &task, &sub_plan)
        .expect("bitmap")
        .expect("stored surrogates");
    assert!(bitmap.contains(nodedb_types::Surrogate::new(7)));
    assert_eq!(bitmap.len(), 1);
}

fn put_kv(core: &mut CoreLoop, key: &[u8], surrogate: u32) {
    let value = nodedb_types::json_to_msgpack(&serde_json::json!({ "v": 1 })).expect("encode");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "kv",
            key,
            value: &value,
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: nodedb_types::Surrogate::new(surrogate),
        })
        .expect("put");
}

/// A key that is not UTF-8 has no text that finds the row again.
#[test]
fn a_kv_scan_bitmap_holds_the_row_of_a_binary_key() {
    let mut harness = make_core();
    put_kv(&mut harness.core, &[0xff, 0x00, 0xfe], 7);
    let sub_plan = kv_scan(nodedb_types::SystemTimeScope::Current);
    assert_only_surrogate_7(&mut harness, sub_plan);
}

/// A row the scan reads at a past cut is in the bitmap after its delete.
#[test]
fn a_kv_scan_bitmap_at_a_cut_holds_a_row_deleted_since() {
    let mut harness = make_core();
    let core = &mut harness.core;
    let now_ms = crate::engine::kv::current_ms();
    let ordinal = i64::try_from(now_ms).expect("now fits") * 1_000_000;
    let scope = core.kv_engine.open_write_scope(Some(ordinal));
    put_kv(core, b"k", 7);
    core.kv_engine.close_write_scope(scope);
    let scope = core.kv_engine.open_write_scope(Some(ordinal + 10));
    core.kv_engine.delete(
        DatabaseId::DEFAULT.as_u64(),
        1,
        "kv",
        &[b"k".to_vec()],
        now_ms,
    );
    core.kv_engine.close_write_scope(scope);

    let at_the_cut = kv_scan(nodedb_types::SystemTimeScope::Pinned {
        ordinal: ordinal + 5,
        cut_marker: 0,
    });
    assert_only_surrogate_7(&mut harness, at_the_cut);
}

/// A row only the transaction staged is in the bitmap under the surrogate
/// its commit stores.
#[test]
fn a_kv_scan_bitmap_holds_a_staged_row() {
    use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;

    let mut harness = make_core();
    let txn_id = crate::types::TxnId::new(3);
    let value = nodedb_types::json_to_msgpack(&serde_json::json!({ "v": 1 })).expect("encode");
    harness
        .core
        .txn_overlay_mut(txn_id)
        .insert_put_with_wal_surrogate(
            (DatabaseId::DEFAULT, TenantId::new(1), "kv".to_string()),
            40,
            &kv_row_identity(b"k"),
            value,
            7,
        )
        .expect("stage");
    let sub_plan = kv_scan(nodedb_types::SystemTimeScope::Current);
    let mut task = task_for(sub_plan.clone());
    task.request.txn_id = Some(txn_id);
    let bitmap = run_bitmap_subplan(&mut harness.core, &task, &sub_plan)
        .expect("bitmap")
        .expect("stored surrogates");
    assert!(bitmap.contains(nodedb_types::Surrogate::new(7)));
    assert_eq!(bitmap.len(), 1);
}
