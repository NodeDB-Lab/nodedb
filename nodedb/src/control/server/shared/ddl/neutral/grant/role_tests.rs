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

/// A tenant-1 state with custom roles `r1` and `r2`, and user `u`
/// holding `roles`. Returns `u`'s committed record.
fn user_holding(state: &SharedState, roles: Vec<Role>) -> StoredUser {
    for name in ["r1", "r2"] {
        state
            .roles
            .create_role(name, TenantId::new(1), None, None)
            .expect("create role");
    }
    let secret = uuid::Uuid::new_v4().to_string();
    state
        .credentials
        .create_user("u", &secret, TenantId::new(1), roles)
        .expect("create u");
    state.credentials.stored_user("u").expect("u exists")
}

fn custom(name: &str) -> Role {
    Role::Custom(name.to_string())
}

#[test]
fn revoke_on_a_base_holding_a_concurrent_grant_keeps_it() {
    let (_dir, state) = test_state();
    let base = user_holding(&state, vec![custom("r1"), custom("r2")]);
    let ta = tenant_admin(10, "ta", vec![Role::TenantAdmin]);
    let (stored, roles) = revoke_plan(&state, &ta, &base, &[custom("r2")]).expect("revoke r2");
    assert_eq!(roles, vec![custom("r1")]);
    assert_eq!(stored.roles, vec!["r1".to_string()]);
}

#[test]
fn grant_on_a_base_without_a_concurrently_revoked_role_keeps_it_out() {
    let (_dir, state) = test_state();
    let base = user_holding(&state, vec![Role::ReadOnly]);
    let ta = tenant_admin(10, "ta", vec![Role::TenantAdmin]);
    let (stored, roles) = grant_plan(&state, &ta, &base, &[custom("r1")]).expect("grant r1");
    assert_eq!(roles, vec![Role::ReadOnly, custom("r1")]);
    assert_eq!(stored.roles, vec!["readonly".to_string(), "r1".to_string()]);
}

#[test]
fn revoke_of_a_role_the_base_lacks_is_42704() {
    let (_dir, state) = test_state();
    let base = user_holding(&state, vec![custom("r1")]);
    let ta = tenant_admin(10, "ta", vec![Role::TenantAdmin]);
    let err = revoke_plan(&state, &ta, &base, &[custom("r2")]).expect_err("u lacks r2");
    assert_eq!(err.sqlstate, "42704");
    assert_eq!(err.message, "user 'u' does not have role 'r2'");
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

#[tokio::test]
async fn revoke_role_from_role_sees_buffered_parent_in_transaction() {
    use crate::control::catalog_entry::CatalogEntry;
    use crate::control::security::catalog::StoredRole;
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};

    let (_dir, state) = test_state();
    let su = superuser();
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(CatalogEntry::PutRole(Box::new(
            StoredRole {
                name: "parent_r".into(),
                tenant_id: 1,
                parent: String::new(),
                created_at: 0,
            },
        ))));
        assert!(ddl_buffer::try_buffer(CatalogEntry::PutRole(Box::new(
            StoredRole {
                name: "child_r".into(),
                tenant_id: 1,
                parent: "parent_r".into(),
                created_at: 0,
            },
        ))));

        let res = revoke_role(&state, &su, &["parent_r".to_string()], "child_r").await;
        assert!(res.is_ok(), "buffered parent must be visible: {res:?}");
        let err = revoke_role(&state, &su, &["other_r".to_string()], "child_r")
            .await
            .expect_err("wrong parent must be refused");
        assert_eq!(err.sqlstate, "42704");
    })
    .await;
}
