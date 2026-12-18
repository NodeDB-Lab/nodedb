// SPDX-License-Identifier: BUSL-1.1

//! In-process SPSC regression tests for Emergency budget exhaustion and recovery:
//! live `document_strict` rows do not consume reclaimable MVCC history, overwrites
//! trigger `ThrottleLevel::Throttled` (never `Suspended`), growing puts reject with
//! `Backpressure`, while `Register` / `PointGet` / `PointDelete` / `Truncate` /
//! `PurgeVersionsBelow` all drain cleanly and recover the engine back to `Normal`.

use std::collections::HashMap;

use nodedb::bridge::dispatch::{BridgeRequest, BridgeResponse};
use nodedb::bridge::envelope::{ErrorCode, Response, Status};
use nodedb::data::executor::core_loop::CoreLoop;
use nodedb::data::executor::core_loop::pressure::ThrottleLevel;
use nodedb_bridge::buffer::{Consumer, Producer};
use nodedb_mem::{EngineId, PressureLevel};
use nodedb_physical::physical_plan::{
    DocumentOp, EnforcementOptions, MetaOp, PhysicalPlan, StorageMode, TextFieldSet,
};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{
    DatabaseId, Hlc, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope, Value,
};

use super::helpers::{make_governor_at, normal_depth};

const STRICT_COLL: &str = "strict_emergency_coll";

fn strict_schema() -> StrictSchema {
    StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String),
        ColumnDef::nullable("payload", ColumnType::String),
    ])
    .expect("strict schema")
}

fn doc_map(id: &str, payload: &str) -> Vec<u8> {
    let mut map = HashMap::new();
    map.insert("id".to_string(), Value::String(id.to_string()));
    map.insert("payload".to_string(), Value::String(payload.to_string()));
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode doc")
}

fn send(
    core: &mut CoreLoop,
    tx: &mut Producer<BridgeRequest>,
    rx: &mut Consumer<BridgeResponse>,
    id: u64,
    plan: PhysicalPlan,
) -> Response {
    let req = crate::cases::core_loop::helpers::make_request_with_id(id, plan);
    tx.try_push(BridgeRequest::unfloored(req))
        .expect("push request");
    core.tick();
    rx.try_pop().expect("pop response").inner
}

fn register_strict_plan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Register {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
        indexes: Vec::new(),
        crdt_enabled: false,
        storage_mode: StorageMode::Strict {
            schema: strict_schema(),
        },
        enforcement: Box::new(EnforcementOptions::default()),
        bitemporal: false,
        conflict_policy: None,
        timeseries: None,
        vector_primary: None,
        vector_fields: Vec::new(),
        declared_columns: Vec::new(),
        declared_key: None,
        text_fields: TextFieldSet::default(),
        incarnation: Hlc::ZERO,
        digest: 0,
        added_columns: Vec::new(),
        pending: None,
    })
}

fn put_plan(doc_id: &str, surrogate: u32, payload: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
        document_id: doc_id.into(),
        value: doc_map(doc_id, payload),
        surrogate: Surrogate::new(surrogate),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    })
}

#[test]
fn emergency_strict_throttles_intake_drains_exempt_ops_and_recovers_on_purge() {
    let (mut core, mut tx, mut rx, _dir) = crate::cases::core_loop::helpers::make_core();
    let gov = make_governor_at(EngineId::DocumentStrict, 0);
    core.set_governor_for_testing(gov.clone());

    let mut next_id = 1_u64;
    let reg = send(&mut core, &mut tx, &mut rx, next_id, register_strict_plan());
    next_id += 1;
    assert_eq!(reg.status, Status::Ok);

    // 1. Live on-disk inserts exceeding the 10 KiB governor limit must charge 0 reclaimable bytes.
    for s in 1..=6_u32 {
        let resp = send(
            &mut core,
            &mut tx,
            &mut rx,
            next_id,
            put_plan(&format!("live_{s}"), s, &"a".repeat(2_048)),
        );
        next_id += 1;
        assert_eq!(resp.status, Status::Ok, "live insert {s} must succeed");
    }
    assert_eq!(
        gov.budget(EngineId::DocumentStrict).allocated(),
        0,
        "live on-disk strict rows must not consume DocumentStrict memory budget"
    );
    assert_eq!(
        gov.engine_pressure(EngineId::DocumentStrict),
        PressureLevel::Normal
    );

    // 2. Superseded versions drive DocumentStrict into Emergency (>= 95%).
    for round in 1..=10 {
        let payload = format!("v{round:02}-{}", "b".repeat(2_048));
        let resp = send(
            &mut core,
            &mut tx,
            &mut rx,
            next_id,
            put_plan("live_1", 1, &payload),
        );
        next_id += 1;
        if resp.status == Status::Error {
            assert_eq!(
                resp.error_code.as_deref(),
                Some(&ErrorCode::Backpressure {
                    engine: EngineId::DocumentStrict.to_string(),
                })
            );
            break;
        }
        if gov.engine_pressure(EngineId::DocumentStrict) == PressureLevel::Emergency {
            break;
        }
    }
    assert_eq!(
        gov.engine_pressure(EngineId::DocumentStrict),
        PressureLevel::Emergency
    );

    // 3. Emergency memory pressure sets Throttled, never Suspended, keeping SPSC intake open.
    core.apply_spsc_pressure();
    assert!(!core.pressure_suspend_reads());
    assert_eq!(core.throttle_level(), ThrottleLevel::Throttled);
    assert_eq!(core.spsc_read_depth(), normal_depth() / 2);

    // 4. Register, reads, deletes, and truncates drain cleanly while growing puts fast-fail.
    let re_reg = send(&mut core, &mut tx, &mut rx, next_id, register_strict_plan());
    next_id += 1;
    assert_eq!(re_reg.status, Status::Ok);

    let read = send(
        &mut core,
        &mut tx,
        &mut rx,
        next_id,
        PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            document_id: "live_1".into(),
            surrogate: Some(Surrogate::new(1)),
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        }),
    );

    next_id += 1;
    assert_eq!(read.status, Status::Ok);

    let rejected = send(
        &mut core,
        &mut tx,
        &mut rx,
        next_id,
        put_plan("blocked", 99, "overflow"),
    );
    next_id += 1;
    assert_eq!(rejected.status, Status::Error);
    assert_eq!(
        rejected.error_code.as_deref(),
        Some(&ErrorCode::Backpressure {
            engine: EngineId::DocumentStrict.to_string(),
        })
    );

    let deleted = send(
        &mut core,
        &mut tx,
        &mut rx,
        next_id,
        PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            document_id: "live_2".into(),
            surrogate: Some(Surrogate::new(2)),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
        }),
    );
    next_id += 1;
    assert_eq!(deleted.status, Status::Ok);

    let truncated = send(
        &mut core,
        &mut tx,
        &mut rx,
        next_id,
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
    );
    next_id += 1;
    assert_eq!(truncated.status, Status::Ok);

    // 5. PurgeVersionsBelow drains under Emergency and restores DocumentStrict to Normal.
    let purged = send(
        &mut core,
        &mut tx,
        &mut rx,
        next_id,
        PhysicalPlan::Meta(MetaOp::PurgeVersionsBelow {
            horizon: i64::MAX / 2,
            batch_units: 64,
            retained: Vec::new(),
            mirror_floors: Vec::new(),
        }),
    );
    next_id += 1;
    assert_eq!(purged.status, Status::Ok);
    assert_eq!(
        gov.engine_pressure(EngineId::DocumentStrict),
        PressureLevel::Normal
    );
    assert_eq!(gov.budget(EngineId::DocumentStrict).allocated(), 0);

    for _ in 0..8 {
        core.apply_spsc_pressure();
    }
    assert_eq!(core.spsc_read_depth(), normal_depth());

    let recovered = send(
        &mut core,
        &mut tx,
        &mut rx,
        next_id,
        put_plan("recovered", 100, "ok"),
    );
    assert_eq!(recovered.status, Status::Ok);
}
