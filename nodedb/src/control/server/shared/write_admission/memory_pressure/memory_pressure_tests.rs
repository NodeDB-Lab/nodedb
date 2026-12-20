// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
use nodedb_physical::physical_plan::{DocumentOp, KvOp, MetaOp, PhysicalPlan};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{CollectionType, DatabaseId, QualifiedCollection, Surrogate, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedEventSource, ReplicatedWrite};
use crate::wal::WalManager;

fn make_state_with_emergency(emergency: EngineId) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut shared = SharedState::new(dispatcher, wal).expect("shared");
    let state = Arc::get_mut(&mut shared).expect("unique");
    let gov = MemoryGovernor::new(GovernorConfig {
        global_ceiling: 1_000_000,
        engine_limits: EngineLimits::uniform(10_000),
    })
    .expect("gov");
    let tok = gov
        .try_reserve(DatabaseId::DEFAULT, TenantId::new(1), emergency, 9_600)
        .expect("reserve 96%");
    std::mem::forget(tok);
    state.governor = Arc::new(gov);

    let mut strict = StoredCollection::stamped_for_test(1, "strict_coll", "owner");
    strict.collection_type = CollectionType::strict(
        StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)]).expect("schema"),
    );
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &strict)
        .expect("put strict");

    let loose = StoredCollection::stamped_for_test(1, "loose_coll", "owner");
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &loose)
        .expect("put loose");

    (shared, dir)
}

fn insert_plan(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: "d1".into(),
        value: vec![0x80],
        surrogate: Surrogate::new(1),
        if_absent: false,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        valid_time: Default::default(),
    })
}

#[test]
fn gate1_rejects_growing_writes_by_mode_and_exempts_non_growing_ops() {
    let (state, _dir) = make_state_with_emergency(EngineId::DocumentStrict);
    let tid = TenantId::new(1);

    let err = check_plan_memory_pressure(
        &state,
        DatabaseId::DEFAULT,
        tid,
        EventSource::User,
        &insert_plan("strict_coll"),
    )
    .expect_err("strict insert must be rejected under DocumentStrict Emergency");
    assert!(matches!(
        err,
        crate::Error::Backpressure {
            engine: EngineId::DocumentStrict
        }
    ));

    // Schemaless stays unaffected when only DocumentStrict is Emergency.
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            tid,
            EventSource::User,
            &insert_plan("loose_coll"),
        )
        .is_ok()
    );

    // Exempt ops on the Emergency strict collection must still pass.
    let delete_plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "strict_coll"),
        document_id: "d1".into(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    });
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            tid,
            EventSource::User,
            &delete_plan,
        )
        .is_ok()
    );

    let truncate_plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "strict_coll"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            tid,
            EventSource::User,
            &truncate_plan,
        )
        .is_ok()
    );

    let purge_plan = PhysicalPlan::Meta(MetaOp::PurgeVersionsBelow {
        horizon: 10,
        batch_units: 1,
        retained: Vec::new(),
        mirror_floors: Vec::new(),
    });
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            tid,
            EventSource::User,
            &purge_plan,
        )
        .is_ok()
    );

    // Follower and Restore replays must never be refused.
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            tid,
            EventSource::RaftFollower,
            &insert_plan("strict_coll"),
        )
        .is_ok()
    );
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            tid,
            EventSource::Restore,
            &insert_plan("strict_coll"),
        )
        .is_ok()
    );
}

#[test]
fn gate1_replicated_entry_check_respects_mode_delete_and_follower_exemptions() {
    let (state, _dir) = make_state_with_emergency(EngineId::DocumentStrict);

    let insert_entry = ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::PointInsert {
            collection: "strict_coll".into(),
            document_id: "d1".into(),
            value: vec![0x80],
            if_absent: false,
            surrogate: 1,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    );
    assert!(matches!(
        check_entry_memory_pressure(&state, &insert_entry),
        Err(crate::Error::Backpressure {
            engine: EngineId::DocumentStrict
        })
    ));

    // Delete entry is exempt.
    let delete_entry = ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::PointDelete {
            collection: "strict_coll".into(),
            document_id: "d1".into(),
            surrogate: Some(1),
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
        },
    );
    assert!(check_entry_memory_pressure(&state, &delete_entry).is_ok());

    // Follower event source on insert entry is exempt.
    let follower = ReplicatedEntry::new(1, 0, 0, insert_entry.write.clone())
        .with_event_source(EventSource::RaftFollower);
    assert!(check_entry_memory_pressure(&state, &follower).is_ok());

    // Delete-only TransactionRedo passes; growing TransactionRedo on strict fails.
    let delete_redo = ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::TransactionRedo {
            body: crate::control::wal_replication::types::RedoBody::Chunked {
                stream: crate::wal::RedoStreamId::Session {
                    vshard: 0,
                    idempotency_key: 1,
                },
                count: 1,
                len: 64,
                keys: Default::default(),
            },
            collections: vec!["strict_coll".into()],
            event_source: ReplicatedEventSource::from(EventSource::User),
            origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
            calvin: None,
            snapshot_ordinal: None,
            adds_storage: false,
        },
    );
    assert!(check_entry_memory_pressure(&state, &delete_redo).is_ok());

    // Non-document engine checks independently (KV Emergency leaves DocumentStrict unaffected).
    let (kv_state, _dir2) = make_state_with_emergency(EngineId::Kv);
    let kv_delete = PhysicalPlan::Kv(KvOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        keys: vec![b"k".to_vec()],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(
        check_plan_memory_pressure(
            &kv_state,
            DatabaseId::DEFAULT,
            TenantId::new(1),
            EventSource::User,
            &kv_delete,
        )
        .is_ok()
    );
}

#[test]
fn gate1_rejects_over_budget_tenant_without_blocking_other_tenant_or_delete() {
    let (mut state, _dir) = make_state_with_emergency(EngineId::Vector);
    let gov = MemoryGovernor::new(GovernorConfig {
        global_ceiling: 200_000,
        engine_limits: EngineLimits::uniform(10_000),
    })
    .expect("gov");
    let t1 = TenantId::new(1);
    let t2 = TenantId::new(2);
    gov.set_tenant_budget(DatabaseId::DEFAULT, t1, 500);
    let tok = gov
        .try_reserve(DatabaseId::DEFAULT, t1, EngineId::Kv, 500)
        .expect("fill t1 quota");
    Arc::get_mut(&mut state).expect("unique").governor = Arc::new(gov);

    let kv_put = PhysicalPlan::Kv(KvOp::Put {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::Pending,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(matches!(
        check_plan_memory_pressure(&state, DatabaseId::DEFAULT, t1, EventSource::User, &kv_put),
        Err(crate::Error::Backpressure {
            engine: EngineId::Kv
        })
    ));
    // Another tenant is unaffected.
    assert!(
        check_plan_memory_pressure(&state, DatabaseId::DEFAULT, t2, EventSource::User, &kv_put)
            .is_ok()
    );
    // Delete (non-growing) is still admitted for the over-budget tenant.
    let kv_delete = PhysicalPlan::Kv(KvOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        keys: vec![b"k".to_vec()],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(
        check_plan_memory_pressure(
            &state,
            DatabaseId::DEFAULT,
            t1,
            EventSource::User,
            &kv_delete
        )
        .is_ok()
    );
    drop(tok);
    assert!(
        check_plan_memory_pressure(&state, DatabaseId::DEFAULT, t1, EventSource::User, &kv_put)
            .is_ok()
    );
}
