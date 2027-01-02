use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{CollectionType, DatabaseId, Lsn};

use super::*;
use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::control::security::auth_fence::permission_view;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::permission_tree::resolver::accessible_resources;
use crate::control::security::permission_tree::scope::TreeKey;
use crate::control::security::permission_tree::types::{
    DEFAULT_DELETE_LEVEL, DEFAULT_LEVELS, DEFAULT_READ_LEVEL, DEFAULT_WRITE_LEVEL,
    PermissionTreeDef,
};
use crate::data::executor::response_codec::encode_raw_document_rows;
use crate::wal::WalManager;

fn test_tree_def(permission_table: &str) -> PermissionTreeDef {
    PermissionTreeDef {
        resource_column: "id".to_owned(),
        graph_index: "idx".to_owned(),
        permission_table: permission_table.to_owned(),
        levels: DEFAULT_LEVELS.iter().map(|s| (*s).to_owned()).collect(),
        read_level: DEFAULT_READ_LEVEL.to_owned(),
        write_level: DEFAULT_WRITE_LEVEL.to_owned(),
        delete_level: DEFAULT_DELETE_LEVEL.to_owned(),
    }
}

fn seed_collection(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    collection_type: CollectionType,
) {
    let mut coll = StoredCollection::stamped_for_test(tenant_id, name, "admin");
    coll.database_id = database_id;
    coll.is_active = true;
    coll.collection_type = collection_type;
    state
        .credentials
        .catalog()
        .put_collection(database_id, &coll)
        .expect("put collection");
}

#[tokio::test]
async fn reload_isolates_failing_tree_source_and_preserves_healthy_trees() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("reload-iso.wal")).expect("open wal"),
    );
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let side: CoreChannelDataSide = sides.pop().expect("data side");
    let state = SharedState::new(dispatcher, wal).expect("shared state");

    let tenant = TenantId::new(1);
    let tid = tenant.as_u64();
    let db1 = DatabaseId::DEFAULT;
    let db2 = DatabaseId::new(2);

    seed_collection(&state, db1, tid, "docs_ok", CollectionType::document());
    seed_collection(&state, db1, tid, "grants_ok", CollectionType::document());
    let kv_schema = StrictSchema::new(vec![
        ColumnDef::required("key", ColumnType::String).with_primary_key(),
    ])
    .expect("kv schema");
    seed_collection(
        &state,
        db1,
        tid,
        "docs_kv_bad",
        CollectionType::kv(kv_schema),
    );
    seed_collection(
        &state,
        db1,
        tid,
        "grants_kv_bad",
        CollectionType::document(),
    );
    seed_collection(&state, db2, tid, "docs_dp_bad", CollectionType::document());
    seed_collection(
        &state,
        db2,
        tid,
        "grants_dp_bad",
        CollectionType::document(),
    );

    let ok_key = TreeKey::new(db1, tid, "docs_ok");
    let ok_grants_key = ok_key.scope.collection("grants_ok");
    let kv_bad_key = TreeKey::new(db1, tid, "docs_kv_bad");
    let dp_bad_key = TreeKey::new(db2, tid, "docs_dp_bad");

    let ok_def = test_tree_def("grants_ok");
    let kv_bad_def = test_tree_def("grants_kv_bad");
    let dp_bad_def = test_tree_def("grants_dp_bad");

    {
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(ok_key.clone(), ok_def.clone());
        cache.register_tree_def(kv_bad_key, kv_bad_def.clone());
        cache.register_tree_def(dp_bad_key.clone(), dp_bad_def.clone());
    }

    let ok_docs_payload = encode_raw_document_rows(&[(
        "child".to_owned(),
        nodedb_types::json_to_msgpack(&serde_json::json!({
            "id": "child",
            "parent_id": "d1"
        }))
        .expect("encode child"),
    )])
    .expect("encode ok docs");
    let ok_grants_payload = encode_raw_document_rows(&[(
        "g1".to_owned(),
        nodedb_types::json_to_msgpack(&serde_json::json!({
            "resource_id": "d1",
            "grantee": "alice",
            "level": "viewer",
            "inherited": false
        }))
        .expect("encode grant"),
    )])
    .expect("encode ok grants");

    let ok_docs_q = ok_key.qualified().as_str().to_owned();
    let ok_grants_q = ok_grants_key.qualified().as_str().to_owned();
    let dp_bad_q = dp_bad_key.qualified().as_str().to_owned();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let state_responder = Arc::clone(&state);
    let responder = tokio::spawn(async move {
        let mut side = side;
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        while !stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
            if let Ok(req) = side.request_rx.try_pop() {
                let reply = match &req.inner.plan {
                    PhysicalPlan::Document(DocumentOp::Scan { collection, .. })
                        if collection.as_str() == ok_docs_q =>
                    {
                        Response {
                            request_id: req.inner.request_id,
                            status: Status::Ok,
                            attempt: 1,
                            partial: false,
                            payload: Payload::from_vec(ok_docs_payload.clone()),
                            watermark_lsn: Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        }
                    }
                    PhysicalPlan::Document(DocumentOp::Scan { collection, .. })
                        if collection.as_str() == ok_grants_q =>
                    {
                        Response {
                            request_id: req.inner.request_id,
                            status: Status::Ok,
                            attempt: 1,
                            partial: false,
                            payload: Payload::from_vec(ok_grants_payload.clone()),
                            watermark_lsn: Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        }
                    }
                    PhysicalPlan::Document(DocumentOp::Scan { collection, .. })
                        if collection.as_str() == dp_bad_q =>
                    {
                        Response {
                            request_id: req.inner.request_id,
                            status: Status::Error,
                            attempt: 1,
                            partial: false,
                            payload: Payload::empty(),
                            watermark_lsn: Lsn::ZERO,
                            error_code: Some(Box::new(ErrorCode::Internal {
                                detail: "simulated corrupt tree source".into(),
                            })),
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        }
                    }
                    _ => Response {
                        request_id: req.inner.request_id,
                        status: Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: Payload::empty(),
                        watermark_lsn: Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    },
                };
                side.response_tx
                    .try_push(BridgeResponse { inner: reply })
                    .expect("response queue has space");
            }
            state_responder.poll_and_route_responses();
            tokio::task::yield_now().await;
        }
    });

    reload_all(&state, None)
        .await
        .expect("broken source must be isolated without failing reload");

    stop.store(true, Ordering::Relaxed);
    responder.await.expect("responder finishes");

    let cache = permission_view(&state, tenant)
        .await
        .expect("permission_view proceeds once reload clears staleness");
    assert!(!cache.progress().is_stale());

    let mut visible = accessible_resources(&cache, &ok_def, ok_key.scope, "alice", &[], "viewer");
    visible.sort();
    assert_eq!(visible, vec!["child", "d1"]);

    assert!(
        accessible_resources(
            &cache,
            &dp_bad_def,
            dp_bad_key.scope,
            "alice",
            &[],
            "viewer"
        )
        .is_empty()
    );
}
