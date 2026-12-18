// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, PressureLevel};
use nodedb_physical::physical_plan::{
    DocumentOp, EnforcementOptions, MetaOp, PhysicalPlan, StorageMode, TextFieldSet,
};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{
    DatabaseId, Hlc, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope, TenantId,
    Value,
};
use nodedb_wal::TombstoneSet;

use super::*;
use crate::bridge::dispatch::BridgeRequest;
use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::pressure::ThrottleLevel;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_request};
use crate::engine::document::store::CollectionConfig;

const TID: u64 = 1;
const STRICT_COLL: &str = "strict_boot_457";
const LOOSE_COLL: &str = "loose_boot_457";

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
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode Value::Object")
}

fn register_op(collection: &str, storage_mode: StorageMode) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Register {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        indexes: Vec::new(),
        crdt_enabled: false,
        storage_mode,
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

fn send(
    core: &mut CoreLoop,
    tx: &mut nodedb_bridge::buffer::Producer<BridgeRequest>,
    rx: &mut nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    plan: PhysicalPlan,
) -> Response {
    tx.try_push(BridgeRequest::unfloored(make_request(plan)))
        .expect("push request");
    core.tick();
    rx.try_pop().expect("pop response").inner
}

#[test]
fn boot_replay_at_emergency_completes_and_drains_exempt_recovery_ops() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Pre-populate strict MVCC history >= 95% of a 4,096-byte budget and shut down cleanly.
    let schema = strict_schema();
    {
        let (mut core, mut tx, mut rx) = make_core_with_dir(dir.path());
        let reg = send(
            &mut core,
            &mut tx,
            &mut rx,
            register_op(
                STRICT_COLL,
                StorageMode::Strict {
                    schema: schema.clone(),
                },
            ),
        );
        assert_eq!(reg.status, Status::Ok);
        for round in 1..=8_u64 {
            let body = format!("payload-{round:02}-{}", "x".repeat(600));
            let put = send(
                &mut core,
                &mut tx,
                &mut rx,
                PhysicalPlan::Document(DocumentOp::PointPut {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
                    document_id: "k1".into(),
                    value: doc_map("k1", &body),
                    surrogate: Surrogate::new(1),
                    pk_bytes: Vec::new(),
                    returning: None,
                    rls_filters: Vec::new(),
                    resolved_sum_targets: Vec::new(),
                    rls_write_check: RlsWriteCheck::NoPolicyApplies,
                    valid_time: Default::default(),
                    expected_version: None,
                }),
            );
            assert_eq!(put.status, Status::Ok);
        }
        let k2_put = send(
            &mut core,
            &mut tx,
            &mut rx,
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
                document_id: "k2".into(),
                value: doc_map("k2", "keep-for-delete"),
                surrogate: Surrogate::new(2),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                valid_time: Default::default(),
                expected_version: None,
            }),
        );
        assert_eq!(k2_put.status, Status::Ok);
    }

    // 2. Restart onto the same directory with a tight 4 KiB budget (~95%+ already stored).
    let gov = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 4_096 * EngineId::ALL.len() * 2,
            engine_limits: EngineLimits::uniform(4_096),
        })
        .expect("governor"),
    );
    let (mut core, mut tx, mut rx) = make_core_with_dir(dir.path());
    core.set_governor_for_testing(gov.clone());
    core.seed_doc_configs(&[
        (
            (
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                STRICT_COLL.to_string(),
            ),
            CollectionConfig::new(STRICT_COLL).with_storage_mode(StorageMode::Strict {
                schema: schema.clone(),
            }),
        ),
        (
            (
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                LOOSE_COLL.to_string(),
            ),
            CollectionConfig::new(LOOSE_COLL),
        ),
    ]);

    replay_wal_and_rebuild_indexes(&mut core, &[], 1, &TombstoneSet::new(), &[])
        .expect("boot replay at Emergency must not return StartupError");

    assert_eq!(
        gov.engine_pressure(EngineId::DocumentStrict),
        PressureLevel::Emergency
    );
    assert_eq!(
        gov.engine_pressure(EngineId::DocumentSchemaless),
        PressureLevel::Normal
    );

    core.apply_spsc_pressure();
    assert_eq!(core.throttle_level(), ThrottleLevel::Throttled);
    assert!(!core.pressure_suspend_reads());

    // 3. schema_rehydrate sends DocumentOp::Register on tick 0; it must drain and succeed.
    let reg = send(
        &mut core,
        &mut tx,
        &mut rx,
        register_op(
            STRICT_COLL,
            StorageMode::Strict {
                schema: schema.clone(),
            },
        ),
    );
    assert_eq!(reg.status, Status::Ok, "Register must drain at Emergency");

    // 4. Reads succeed; growing writes to DocumentStrict reject immediately;
    //    writes to unaffected DocumentSchemaless succeed.
    let get = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            document_id: "k2".into(),
            surrogate: Some(Surrogate::new(2)),
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        }),
    );
    assert_eq!(
        get.status,
        Status::Ok,
        "SELECT/PointGet must drain at Emergency"
    );

    let blocked = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            document_id: "blocked".into(),
            value: doc_map("blocked", "nope"),
            surrogate: Surrogate::new(3),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        }),
    );
    assert_eq!(blocked.status, Status::Error);
    assert_eq!(
        blocked.error_code.as_deref(),
        Some(&ErrorCode::Backpressure {
            engine: EngineId::DocumentStrict.to_string(),
        })
    );

    let loose_ok = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, LOOSE_COLL),
            document_id: "l1".into(),
            value: doc_map("l1", "ok"),
            surrogate: Surrogate::new(10),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        }),
    );
    assert_eq!(
        loose_ok.status,
        Status::Ok,
        "DocumentSchemaless writes must stay unaffected"
    );

    // 5. Exempt delete, truncate, and PurgeVersionsBelow drain and clear Emergency.
    let del = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            document_id: "k2".into(),
            surrogate: Some(Surrogate::new(2)),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
        }),
    );
    assert_eq!(
        del.status,
        Status::Ok,
        "PointDelete must drain at Emergency"
    );

    let trunc = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
    );
    assert_eq!(trunc.status, Status::Ok, "Truncate must drain at Emergency");

    let purge = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Meta(MetaOp::PurgeVersionsBelow {
            horizon: i64::MAX / 2,
            batch_units: 64,
            retained: Vec::new(),
            mirror_floors: Vec::new(),
        }),
    );
    assert_eq!(
        purge.status,
        Status::Ok,
        "PurgeVersionsBelow must drain at Emergency"
    );
    assert_eq!(
        gov.engine_pressure(EngineId::DocumentStrict),
        PressureLevel::Normal
    );

    // 6. Fresh growing writes succeed again after purge recovery.
    let recovered = send(
        &mut core,
        &mut tx,
        &mut rx,
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, STRICT_COLL),
            document_id: "fresh".into(),
            value: doc_map("fresh", "ok"),
            surrogate: Surrogate::new(11),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        }),
    );
    assert_eq!(recovered.status, Status::Ok);
}
