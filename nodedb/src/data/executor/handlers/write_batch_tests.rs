// SPDX-License-Identifier: BUSL-1.1

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

use super::*;
use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::document::store::CollectionConfig;
use crate::types::RequestId;

fn put_task(id: u64, priority: Priority) -> ExecutionTask {
    put_task_in(id, priority, "docs")
}

fn put_task_in(id: u64, priority: Priority, collection: &str) -> ExecutionTask {
    let mut req = make_default_task().request;
    req.request_id = RequestId::new(id);
    req.priority = priority;
    req.plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: format!("doc-{id}"),
        value: crate::data::executor::doc_format::encode_to_msgpack(&serde_json::json!({"v": id})),
        surrogate: Surrogate::new(id as u32),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });

    ExecutionTask::new(req)
}

fn read_task(id: u64, priority: Priority) -> ExecutionTask {
    let mut req = make_default_task().request;
    req.request_id = RequestId::new(id);
    req.priority = priority;
    ExecutionTask::new(req)
}

#[test]
fn write_batch_respects_8_4_2_ratio_and_does_not_starve_low() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, mut resp_rx) = make_core_with_dir(dir.path());
    for id in 1..=10 {
        core.task_queue.push(put_task(id, Priority::Critical));
    }
    for id in 101..=104 {
        core.task_queue.push(put_task(id, Priority::High));
    }
    for id in 201..=202 {
        core.task_queue.push(read_task(id, Priority::Normal));
    }

    assert_eq!(core.poll_write_batch(), 12);
    assert_eq!(core.drain_cycle, 12);
    let first_ids: Vec<u64> = (0..12)
        .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
        .collect();
    assert_eq!(first_ids, vec![1, 2, 3, 4, 5, 6, 7, 8, 101, 102, 103, 104]);

    assert_eq!(core.poll_write_batch(), 0);
    assert!(core.poll_one());
    assert_eq!(core.poll_write_batch(), 0);
    assert!(core.poll_one());
    assert_eq!(core.drain_cycle, 14);
    let low_ids: Vec<u64> = (0..2)
        .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
        .collect();
    assert_eq!(low_ids, vec![201, 202]);

    assert_eq!(core.poll_write_batch(), 2);
    let tail_ids: Vec<u64> = (0..2)
        .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
        .collect();
    assert_eq!(tail_ids, vec![9, 10]);
}

#[test]
fn write_batch_stops_at_critical_8_slot_boundary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, mut resp_rx) = make_core_with_dir(dir.path());
    for id in 1..=10 {
        core.task_queue.push(put_task(id, Priority::Critical));
    }
    for id in 101..=104 {
        core.task_queue.push(read_task(id, Priority::High));
    }
    for id in 201..=202 {
        core.task_queue.push(read_task(id, Priority::Normal));
    }

    assert_eq!(core.poll_write_batch(), 8);
    assert_eq!(core.drain_cycle, 8);
    let crit_ids: Vec<u64> = (0..8)
        .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
        .collect();
    assert_eq!(crit_ids, vec![1, 2, 3, 4, 5, 6, 7, 8]);

    for expected in [101, 102, 103, 104, 201, 202] {
        assert_eq!(core.poll_write_batch(), 0);
        assert!(core.poll_one());
        let got = resp_rx.try_pop().expect("resp").inner.request_id.as_u64();
        assert_eq!(got, expected);
    }
    assert_eq!(core.poll_write_batch(), 2);
}

#[test]
fn single_put_bailout_restores_drain_cycle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    core.drain_cycle = 5;
    core.task_queue.push(put_task(1, Priority::Critical));
    core.task_queue.push(read_task(2, Priority::Critical));

    assert_eq!(core.poll_write_batch(), 0);
    assert_eq!(core.drain_cycle, 5);
    assert_eq!(
        core.task_queue
            .peek_next(core.drain_cycle)
            .map(|t| t.request_id().as_u64()),
        Some(1)
    );
}

#[test]
fn poll_write_batch_rejects_over_budget_put_and_commits_healthy_sibling() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, mut resp_rx) = make_core_with_dir(dir.path());
    let strict_schema =
        StrictSchema::new(vec![ColumnDef::required("v", ColumnType::Int64)]).expect("schema");
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(1), "strict_docs".into()),
        CollectionConfig::new("strict_docs").with_storage_mode(StorageMode::Strict {
            schema: strict_schema,
        }),
    );

    let gov = MemoryGovernor::new(GovernorConfig {
        global_ceiling: 1_000_000,
        engine_limits: EngineLimits::uniform(10_000),
    })
    .expect("gov");
    let token = gov
        .try_reserve(
            DatabaseId::DEFAULT,
            TenantId::new(1),
            EngineId::DocumentStrict,
            9_600,
        )
        .expect("reserve 96%");
    std::mem::forget(token);
    core.set_governor_for_testing(std::sync::Arc::new(gov));

    core.task_queue
        .push(put_task_in(1, Priority::Normal, "strict_docs"));
    core.task_queue
        .push(put_task_in(2, Priority::Normal, "loose_docs"));

    assert_eq!(core.poll_write_batch(), 2);

    let r1 = resp_rx.try_pop().expect("strict resp").inner;
    let r2 = resp_rx.try_pop().expect("loose resp").inner;
    assert_eq!(r1.request_id.as_u64(), 1);
    assert_eq!(r1.status, Status::Error);
    assert_eq!(
        r1.error_code.as_deref(),
        Some(&ErrorCode::Backpressure {
            engine: EngineId::DocumentStrict.to_string(),
        })
    );
    assert_eq!(r2.request_id.as_u64(), 2);
    assert_eq!(r2.status, Status::Ok);
    assert_eq!(
        crate::control::server::shared::sql::staging_predicates::extract_affected_count(
            &r2.payload
        ),
        Some(1),
        "coalesced PointPut response must report affected == 1"
    );

    // Rejected put was never applied; healthy sibling was committed.
    assert!(
        core.sparse
            .get(
                0,
                1,
                "strict_docs",
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(1))
            )
            .expect("sparse get")
            .is_none()
    );
    assert!(
        core.sparse
            .get(
                0,
                1,
                "loose_docs",
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(2))
            )
            .expect("sparse get")
            .is_some()
    );
}
