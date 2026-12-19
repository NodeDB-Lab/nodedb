use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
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

fn with_role(tenant_id: u64, role: Role) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        100,
        "viewer",
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        vec![role],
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

fn row_users(res: Vec<DdlResult>) -> Vec<String> {
    match &res[0] {
        DdlResult::Rows(rows) => rows
            .rows
            .iter()
            .map(|r| {
                r["auth_user_id"]
                    .as_str()
                    .expect("auth_user_id")
                    .to_string()
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn list_auth_keys_scopes_rows_to_caller_tenant_for_non_superusers() {
    let (state, _dir) = test_state();
    state
        .auth_api_keys
        .create_key("u_t1", 1, vec!["read".into()], 0, 0, 0)
        .expect("t1 key");
    state
        .auth_api_keys
        .create_key("u_t2", 2, vec!["read".into()], 0, 0, 0)
        .expect("t2 key");

    let t1 = with_role(1, Role::TenantAdmin);
    let t2 = with_role(2, Role::TenantAdmin);
    let su = superuser();

    let all_t1 = row_users(list_auth_keys(&state, &t1, &["LIST", "AUTH", "KEYS"]).expect("t1"));
    assert_eq!(all_t1, vec!["u_t1".to_string()]);

    let filtered_foreign = row_users(
        list_auth_keys(
            &state,
            &t1,
            &["LIST", "AUTH", "KEYS", "FOR", "AUTH", "USER", "'u_t2'"],
        )
        .expect("foreign filter"),
    );
    assert!(filtered_foreign.is_empty());

    let all_t2 = row_users(list_auth_keys(&state, &t2, &["LIST", "AUTH", "KEYS"]).expect("t2"));
    assert_eq!(all_t2, vec!["u_t2".to_string()]);

    let all_su = row_users(list_auth_keys(&state, &su, &["LIST", "AUTH", "KEYS"]).expect("su"));
    assert_eq!(all_su.len(), 2);
    assert!(all_su.contains(&"u_t1".to_string()));
    assert!(all_su.contains(&"u_t2".to_string()));

    for role in [
        Role::ReadWrite,
        Role::ReadOnly,
        Role::Custom("analyst".into()),
    ] {
        let caller = with_role(1, role);
        for cmd in [
            &["LIST", "AUTH", "KEYS"][..],
            &["LIST", "AUTH", "KEYS", "FOR", "AUTH", "USER", "'u_t1'"][..],
        ] {
            let err =
                list_auth_keys(&state, &caller, cmd).expect_err("non-admin caller must be denied");
            assert_eq!(err.sqlstate, "42501");
        }
    }
}

#[test]
fn create_auth_key_refuses_an_unreadable_expiry() {
    let (state, _dir) = test_state();
    let su = superuser();
    for value in ["abc", "-3d", "1.5d", "0", "0d", "''"] {
        let parts = [
            "CREATE", "AUTH", "KEY", "FOR", "AUTH", "USER", "'u1'", "WITH", "SCOPES", "'read'",
            "EXPIRES", value,
        ];
        let e = create_auth_key(&state, &su, &parts).expect_err("unreadable EXPIRES");
        assert_eq!(e.sqlstate, "42601", "{value}");
    }
    let parts = [
        "CREATE", "AUTH", "KEY", "FOR", "AUTH", "USER", "'u1'", "EXPIRES",
    ];
    assert_eq!(
        create_auth_key(&state, &su, &parts).unwrap_err().sqlstate,
        "42601"
    );
    assert!(state.auth_api_keys.list_all().is_empty());
}

#[test]
fn create_auth_key_splits_a_scope_list_written_without_a_space() {
    let (state, _dir) = test_state();
    let su = superuser();
    let parts = [
        "CREATE", "AUTH", "KEY", "FOR", "AUTH", "USER", "'u1'", "WITH", "SCOPES", "'a','b'",
    ];
    create_auth_key(&state, &su, &parts).expect("create key");
    let keys = state.auth_api_keys.list_all();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].scopes, vec!["a".to_string(), "b".to_string()]);
}
