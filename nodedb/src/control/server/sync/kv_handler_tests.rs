use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use nodedb_types::sync::wire::{EngineKind, stream_id_for};
use nodedb_types::value::Value;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::auth_lease::LeaseTiming;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::permission_tree::TreeScope;
use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
use crate::control::state::SharedState;
use crate::wal::WalManager;

fn kv_state() -> (
    Arc<SharedState>,
    Vec<crate::bridge::dispatch::CoreChannelDataSide>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("kv-handler.wal")).expect("wal"));
    let (dispatcher, sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, sides, dir)
}

fn kv_identity(tenant: TenantId, db: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "kv-sync-user",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(db),
        DatabaseSet::Some(smallvec::smallvec![db]),
    )
}

async fn seed_kv_tree(state: &SharedState, tenant: TenantId, db: DatabaseId, level: Option<&str>) {
    let def = PermissionTreeDef {
        resource_column: "id".into(),
        graph_index: "kv_tree".into(),
        permission_table: "kv_grants".into(),
        levels: ["none", "viewer", "commenter", "editor", "owner"]
            .iter()
            .map(|l| (*l).to_owned())
            .collect(),
        read_level: "viewer".into(),
        write_level: "editor".into(),
        delete_level: "owner".into(),
    };
    let scope = TreeScope::new(db, tenant.as_u64());
    let mut cache = state.permission_cache.write().await;
    cache.register_tree_def(scope.collection("sessions"), def);
    if let Some(level) = level {
        cache.put_grant(
            scope,
            &PermissionGrant {
                resource_id: "r1".into(),
                grantee: "42".into(),
                level: level.into(),
                inherited: false,
            },
        );
    }
    cache.progress_mut().install_reload(&[]);
}

fn provenance(collection: &str, seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id: 1,
        epoch: 1,
        stream_id: stream_id_for(EngineKind::Kv, collection),
        seq,
    }
}

#[tokio::test]
async fn kv_sync_apply_enforces_fenced_permission_tree_before_dispatch() {
    let tenant = TenantId::new(1);
    let db = DatabaseId::DEFAULT;
    let (state, mut sides, _dir) = kv_state();
    let identity = kv_identity(tenant, db);
    seed_kv_tree(&state, tenant, db, Some("editor")).await;

    let dispatcher = SharedStateKvDispatcher {
        shared: &state,
        identity: Some(&identity),
        verified_jwt: None,
        session_id: None,
        database_id: db,
        peer_addr: "127.0.0.1:4000",
    };
    let body = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([(
        "owner".to_string(),
        Value::String("42".to_string()),
    )])))
    .expect("encode body");

    // Delete requires owner level; editor is rejected before Data-Plane dispatch.
    let err = dispatcher
        .apply(
            tenant,
            KvPushWrite {
                collection: "sessions".into(),
                key: b"k1".to_vec(),
                op: KvPushWriteOp::Delete,
                provenance: provenance("sessions", 1),
            },
        )
        .await
        .expect_err("delete without owner level must fail closed");
    assert!(
        matches!(&err, crate::Error::RejectedAuthz { resource, .. } if resource.contains("permission tree")),
        "expected permission tree denial, got {err:?}"
    );

    // Lapsed cluster authorization lease rejects Put before Data-Plane dispatch.
    let timing =
        LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1)).expect("timing");
    assert!(state.authorization_fence.install_timing(timing));
    let behind = dispatcher
        .apply(
            tenant,
            KvPushWrite {
                collection: "sessions".into(),
                key: b"k2".to_vec(),
                op: KvPushWriteOp::Put { body, ttl_ms: 0 },
                provenance: provenance("sessions", 2),
            },
        )
        .await
        .expect_err("lapsed cluster lease must reject Put via auth fence");
    assert!(
        matches!(behind, crate::Error::AuthorizationStateBehind { .. }),
        "expected AuthorizationStateBehind, got {behind:?}"
    );
    assert!(
        sides.remove(0).request_rx.try_pop().is_err(),
        "denied sync KV writes must never dispatch to Data Plane"
    );
}
