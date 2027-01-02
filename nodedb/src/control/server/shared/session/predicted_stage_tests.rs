use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::{Payload, PhysicalPlan, Status};
use crate::control::server::shared::session::read_set::ReadKey;
use crate::control::server::shared::session::txn_snapshot::TxnSnapshotCut;
use crate::types::{DatabaseId, Lsn, RequestId, TenantId};
use crate::wal::WalManager;
use nodedb_physical::physical_plan::{ColumnarOp, KvOp, SpatialOp, VectorOp};
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope};
use std::sync::Arc;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("pred-stage.wal")).expect("wal"));
    let (dispatcher, _rx) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_predicted_stage_test",
        TenantId::new(1),
        vec![crate::control::security::identity::Role::Superuser],
        true,
        None,
        crate::control::security::identity::DatabaseSet::All,
    )
}

#[tokio::test]
async fn unkeyed_dml_stages_and_records_predicate_read_under_snapshot() {
    let (state, _dir) = test_state();
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5390".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    sessions.install_tx_snapshot(
        addr,
        TxnSnapshotCut {
            ordinal: 10,
            cut_marker: 0,
        },
        None,
    );
    let session_id = SessionId::from(&addr);
    let ok_payload =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 1 })).expect("payload");
    let dispatch = |_task: PhysicalTask| {
        let payload = ok_payload.clone();
        async move {
            Ok(Response {
                request_id: RequestId::new(1),
                status: Status::Ok,
                attempt: 1,
                partial: false,
                payload: Payload::from_vec(payload),
                watermark_lsn: Lsn::ZERO,
                error_code: None,
                stage_vote: None,
                read_vshards: ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            })
        }
    };

    let col_update = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Columnar(ColumnarOp::Update {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "col_tbl"),
            filters: Vec::new(),
            updates: Vec::new(),
            system_from: None,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            system_time: SystemTimeScope::Current,
            returning: None,
            rls_filters: Vec::new(),
            assigns_key: false,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let kv_del = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Kv(KvOp::PredicateDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv_tbl"),
            filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            limit: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let sp_del = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Spatial(SpatialOp::Delete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sp_tbl"),
            field: "geom".into(),
            surrogate: None,
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    for task in [col_update, kv_del, sp_del] {
        let route =
            stage_predicted_write(&state, &identity(), &sessions, session_id, task, &dispatch)
                .await
                .expect("stage unkeyed DML");
        assert!(matches!(route, InTxnRoute::Staged(_)));
    }

    let entries = sessions.take_read_set(addr);
    let collections: Vec<(&str, &ReadKey)> = entries
        .iter()
        .map(|e| (e.collection.as_str(), &e.key))
        .collect();
    assert_eq!(
        collections,
        vec![
            ("col_tbl", &ReadKey::Predicate),
            ("kv_tbl", &ReadKey::Predicate),
            ("sp_tbl", &ReadKey::Predicate),
        ]
    );

    let keyed = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Vector(VectorOp::DirectInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vec_tbl"),
            field: "emb".into(),
            surrogate: Surrogate::new(1),
            pk_bytes: b"k1".to_vec(),
            vector: vec![1.0, 0.0],
            payload: Vec::new(),
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let route = stage_predicted_write(&state, &identity(), &sessions, session_id, keyed, &dispatch)
        .await
        .expect("stage keyed insert");
    assert!(matches!(route, InTxnRoute::Staged(_)));
    let sp_insert = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Spatial(SpatialOp::Insert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sp_ins_tbl"),
            field: "geom".into(),
            surrogate: Surrogate::new(2),
            geometry: SridGeometry::new(Srid::WGS84, Geometry::point(0.0, 0.0)),
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let route = stage_predicted_write(
        &state,
        &identity(),
        &sessions,
        session_id,
        sp_insert,
        &dispatch,
    )
    .await
    .expect("stage keyed spatial insert");
    assert!(matches!(route, InTxnRoute::Staged(_)));
    assert!(
        sessions.take_read_set(addr).is_empty(),
        "keyed insert must not add a predicate read"
    );
}
