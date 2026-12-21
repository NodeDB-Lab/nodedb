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
    let bitmap = run_bitmap_subplan(&mut harness.core, &task, &sub_plan).expect("bitmap");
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
