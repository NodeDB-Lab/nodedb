use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::DatabaseId;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::apikey::KeyScope;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::jit::auth_user::{
    AuthUserRecord, LOCAL_PROVIDER, namespaced_auth_user_key,
};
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

fn identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

#[test]
fn read_only_status_permits_reads_and_blocks_writes_from_auth_users_and_context() {
    let (state, _dir) = test_state();
    let id = identity(51);
    state
        .auth_users
        .upsert(AuthUserRecord {
            id: namespaced_auth_user_key(1, LOCAL_PROVIDER, "51"),
            username: "alice".into(),
            email: String::new(),
            tenant_id: 1,
            provider: LOCAL_PROVIDER.into(),
            first_seen: 0,
            last_seen: 0,
            is_active: true,
            status: AuthStatus::ReadOnly,
            is_external: false,
            synced_claims: HashMap::new(),
            escalation_suspensions: 0,
        })
        .expect("seed read_only auth user");

    let ctx = AuthContext::from_identity(&id, "s_ro".into());
    assert_eq!(
        effective_account_status(&state, &id, &ctx),
        AuthStatus::ReadOnly
    );
    assert!(
        check_account_status_for_operation(&state, &id, &ctx, "127.0.0.1", "point_get").is_ok()
    );
    assert!(
        check_account_status_for_operation(&state, &id, &ctx, "127.0.0.1", "point_put").is_err()
    );
    assert!(check_account_status_for_operation(&state, &id, &ctx, "127.0.0.1", "kv_put").is_err());
    assert!(check_write_status(&state, &id, &ctx, "127.0.0.1").is_err());
}

#[test]
fn restricted_status_enforces_write_ban_and_scope_ceiling() {
    let (state, _dir) = test_state();
    let id = identity(52);
    state
        .scope_defs
        .define(
            "orders:read",
            vec![("read".into(), "orders".into())],
            vec![],
            "admin",
        )
        .expect("define scope");

    let mut no_scopes_ctx = AuthContext::from_identity(&id, "s_res_empty".into());
    no_scopes_ctx.status = AuthStatus::Restricted;
    // Fails closed without scopes.
    assert!(
        check_account_status_for_operation(&state, &id, &no_scopes_ctx, "127.0.0.1", "point_get")
            .is_err()
    );
    assert!(check_write_status(&state, &id, &no_scopes_ctx, "127.0.0.1").is_err());

    let mut scoped_ctx = AuthContext::from_identity(&id, "s_res_scoped".into());
    scoped_ctx.status = AuthStatus::Restricted;
    scoped_ctx.permissions = vec!["orders:read".into()];

    assert!(
        check_account_status_for_operation(&state, &id, &scoped_ctx, "127.0.0.1", "point_get")
            .is_ok()
    );
    assert!(
        check_account_status_for_operation(&state, &id, &scoped_ctx, "127.0.0.1", "point_put")
            .is_err()
    );
    assert!(
        check_restricted_collection_access(
            &state,
            &id,
            &scoped_ctx,
            "127.0.0.1",
            "orders",
            Permission::Read,
        )
        .is_ok()
    );
    assert!(
        check_restricted_collection_access(
            &state,
            &id,
            &scoped_ctx,
            "127.0.0.1",
            "secrets",
            Permission::Read,
        )
        .is_err()
    );
    assert!(
        check_restricted_collection_access(
            &state,
            &id,
            &scoped_ctx,
            "127.0.0.1",
            "orders",
            Permission::Write,
        )
        .is_err()
    );
}

#[test]
fn api_key_scope_admission_blocks_unauthorized_operations() {
    let read_only_key = identity(53).with_api_key_scopes(vec![KeyScope {
        permission: "read".into(),
        collection: "orders".into(),
    }]);
    assert!(check_api_key_scope_admission(&read_only_key, "point_get").is_ok());
    assert!(check_api_key_scope_admission(&read_only_key, "kv_get").is_ok());
    assert!(check_api_key_scope_admission(&read_only_key, "point_put").is_err());
    assert!(check_api_key_scope_admission(&read_only_key, "kv_put").is_err());
    assert!(check_api_key_scope_admission(&read_only_key, "crdt_apply").is_err());
    assert!(check_api_key_scope_admission(&read_only_key, "auth_exchange_key").is_err());

    let write_only_key = identity(54).with_api_key_scopes(vec![KeyScope {
        permission: "write".into(),
        collection: "orders".into(),
    }]);
    assert!(check_api_key_scope_admission(&write_only_key, "point_put").is_ok());
    assert!(check_api_key_scope_admission(&write_only_key, "kv_get").is_err());
}
