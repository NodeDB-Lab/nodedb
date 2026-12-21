use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::DatabaseSet;
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("grant-role.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (dir, state)
}

fn tenant_admin(id: u64, username: &str, roles: Vec<Role>) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        id,
        username,
        TenantId::new(1),
        AuthMethod::ScramSha256,
        roles,
        None,
        DatabaseSet::All,
    )
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(0),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn tenant_admin_cannot_grant_or_revoke_cluster_admin() {
    let (_dir, state) = test_state();
    let secret = uuid::Uuid::new_v4().to_string();
    state
        .credentials
        .create_user("ta", &secret, TenantId::new(1), vec![Role::TenantAdmin])
        .expect("create ta");
    state
        .credentials
        .create_user("alice", &secret, TenantId::new(1), vec![Role::ReadOnly])
        .expect("create alice");
    state
        .credentials
        .create_user(
            "ca_user",
            &secret,
            TenantId::new(1),
            vec![Role::ClusterAdmin],
        )
        .expect("create ca_user");
    state
        .roles
        .create_role("custom_r", TenantId::new(1), None, None)
        .expect("create custom_r");

    let ta = tenant_admin(10, "ta", vec![Role::TenantAdmin]);
    let ta_with_ca = tenant_admin(11, "ta_ca", vec![Role::TenantAdmin, Role::ClusterAdmin]);

    for role_name in ["cluster_admin", "CLUSTER_ADMIN"] {
        for target in ["alice", "ta", "custom_r"] {
            for caller in [&ta, &ta_with_ca] {
                let err = grant_role(&state, caller, &[role_name.to_string()], target)
                    .await
                    .expect_err("non-superuser must not grant cluster_admin");
                assert_eq!(err.sqlstate, "42501");
            }
        }
        for target in ["ca_user", "custom_r"] {
            for caller in [&ta, &ta_with_ca] {
                let err = revoke_role(&state, caller, &[role_name.to_string()], target)
                    .await
                    .expect_err("non-superuser must not revoke cluster_admin");
                assert_eq!(err.sqlstate, "42501");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn superuser_can_grant_and_revoke_cluster_admin() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let secret = uuid::Uuid::new_v4().to_string();
    state
        .credentials
        .create_user("alice", &secret, TenantId::new(1), vec![Role::ReadOnly])
        .expect("create alice");

    let su = superuser();
    grant_role(state, &su, &["cluster_admin".to_string()], "alice")
        .await
        .expect("superuser can grant cluster_admin");
    let after_grant = state
        .credentials
        .stored_user("alice")
        .expect("alice exists");
    assert!(after_grant.roles.contains(&"cluster_admin".to_string()));

    revoke_role(state, &su, &["cluster_admin".to_string()], "alice")
        .await
        .expect("superuser can revoke cluster_admin");
    let after_revoke = state
        .credentials
        .stored_user("alice")
        .expect("alice exists");
    assert!(!after_revoke.roles.contains(&"cluster_admin".to_string()));

    cluster.shutdown().await;
}
