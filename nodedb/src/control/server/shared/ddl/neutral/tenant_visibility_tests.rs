use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::jit::auth_user::AuthUserRecord;
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn regular(tenant_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        500,
        "viewer",
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[test]
fn visibility_checks_resolve_auth_users_credentials_orgs_roles_and_teams() {
    let (state, _dir) = test_state();
    state
        .auth_users
        .upsert(AuthUserRecord {
            id: "auth_t1".into(),
            username: "auth_t1".into(),
            email: String::new(),
            tenant_id: 1,
            provider: "test".into(),
            first_seen: 0,
            last_seen: 0,
            is_active: true,
            status: AuthStatus::Active,
            is_external: true,
            synced_claims: Default::default(),
            escalation_suspensions: 0,
        })
        .expect("auth user t1");
    let cred_t2 = state
        .credentials
        .create_user(
            "cred_u2",
            "strong-secret-pw-123",
            TenantId::new(2),
            vec![Role::ReadWrite],
        )
        .expect("cred user t2")
        .to_string();
    state.orgs.create_org("org_1", "Org 1", 1).expect("org_1");
    state.orgs.create_org("org_2", "Org 2", 2).expect("org_2");
    state
        .roles
        .create_role("role_1", TenantId::new(1), None, None)
        .expect("role_1");
    state
        .roles
        .create_role("role_2", TenantId::new(2), None, None)
        .expect("role_2");

    let t1 = regular(1);
    let su = superuser();

    assert_eq!(auth_user_tenant(&state, &cred_t2), Some(2));
    assert!(auth_user_visible(&state, &t1, "auth_t1"));
    assert!(!auth_user_visible(&state, &t1, &cred_t2));
    assert!(!auth_user_visible(&state, &t1, "missing_id"));
    assert!(auth_user_visible(&state, &su, &cred_t2));

    assert!(org_visible(&state, &t1, "org_1"));
    assert!(!org_visible(&state, &t1, "org_2"));
    assert!(org_visible(&state, &su, "org_2"));

    assert!(grantee_visible(&state, &t1, "ORG", "org_1"));
    assert!(!grantee_visible(&state, &t1, "ORG", "org_2"));
    assert!(grantee_visible(&state, &t1, "ROLE", "role_1"));
    assert!(!grantee_visible(&state, &t1, "ROLE", "role_2"));
    assert!(!grantee_visible(&state, &t1, "TEAM", "team_1"));
    assert!(grantee_visible(&state, &su, "TEAM", "team_1"));
    assert!(grantee_visible(&state, &t1, "USER", "auth_t1"));
    assert!(!grantee_visible(&state, &t1, "USER", &cred_t2));
}
