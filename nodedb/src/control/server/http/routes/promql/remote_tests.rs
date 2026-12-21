use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::auth_lease::LeaseTiming;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::permission_tree::TreeScope;
use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

fn remote_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("promql-remote.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

fn remote_auth(tenant: TenantId, db: DatabaseId) -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "prom-writer",
        tenant,
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        Some(db),
        DatabaseSet::Some(smallvec::smallvec![db]),
    );
    let mut auth = AuthContext::from_identity(&identity, "prom-remote-test".into());
    auth.database_id = Some(db);
    auth
}

fn ingest_plan(db: DatabaseId, collection: &str) -> PhysicalPlan {
    PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(db, collection),
        payload: b"cpu_usage value=1.0 1000".to_vec(),
        format: "ilp".into(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

#[tokio::test]
async fn remote_write_policy_enforces_fenced_permission_tree_and_fails_closed_on_lapsed_lease() {
    let tenant = TenantId::new(1);
    let db = DatabaseId::DEFAULT;
    let (state, _dir) = remote_state();
    let auth = remote_auth(tenant, db);

    let scope = TreeScope::new(db, tenant.as_u64());
    {
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(
            scope.collection("cpu_usage"),
            PermissionTreeDef {
                resource_column: "id".into(),
                graph_index: "prom_tree".into(),
                permission_table: "prom_grants".into(),
                levels: ["none", "viewer", "commenter", "editor", "owner"]
                    .iter()
                    .map(|l| (*l).to_owned())
                    .collect(),
                read_level: "viewer".into(),
                write_level: "editor".into(),
                delete_level: "owner".into(),
            },
        );
        cache.put_grant(
            scope,
            &PermissionGrant {
                resource_id: "series_1".into(),
                grantee: "42".into(),
                level: "viewer".into(),
                inherited: false,
            },
        );
        cache.progress_mut().install_reload(&[]);
    }

    // Viewer grant is below write level ("editor") -> refused.
    let mut plan = ingest_plan(db, "cpu_usage");
    let denied = enforce_remote_write_policy(&state, tenant, db, &auth, &mut plan)
        .await
        .expect_err("viewer grant must not satisfy permission-tree write level");
    assert!(
        matches!(&denied, crate::Error::RejectedAuthz { resource, .. } if resource.contains("permission tree")),
        "expected permission-tree denial, got {denied:?}"
    );

    // Upgrade grant to editor -> admitted.
    {
        let mut cache = state.permission_cache.write().await;
        cache.put_grant(
            scope,
            &PermissionGrant {
                resource_id: "series_1".into(),
                grantee: "42".into(),
                level: "editor".into(),
                inherited: false,
            },
        );
    }
    let mut ok_plan = ingest_plan(db, "cpu_usage");
    enforce_remote_write_policy(&state, tenant, db, &auth, &mut ok_plan)
        .await
        .expect("editor grant must admit remote write");

    // Lapsed cluster authorization lease fails closed.
    let timing =
        LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1)).expect("timing");
    assert!(state.authorization_fence.install_timing(timing));
    let mut stale_plan = ingest_plan(db, "cpu_usage");
    let behind = enforce_remote_write_policy(&state, tenant, db, &auth, &mut stale_plan)
        .await
        .expect_err("lapsed cluster lease must fail closed");
    assert!(matches!(
        behind,
        crate::Error::AuthorizationStateBehind { .. }
    ));
}
