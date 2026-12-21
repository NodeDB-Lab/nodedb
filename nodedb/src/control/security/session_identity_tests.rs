use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::apikey::{CreateKeyParams, KeyScope};
use crate::control::security::identity::{Permission, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

#[test]
fn api_key_record_identity_preserves_and_rebuilds_scope_ceiling() {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");

    let user_id = state
        .credentials
        .create_service_account(
            "scoped-svc",
            TenantId::new(1),
            vec![Role::TenantAdmin],
            vec![DatabaseId::DEFAULT],
        )
        .expect("create service account");

    let scope = vec![KeyScope {
        permission: "read".into(),
        collection: "orders".into(),
    }];
    let token = state
        .api_keys
        .create_key(
            CreateKeyParams {
                username: "scoped-svc",
                user_id,
                tenant_id: TenantId::new(1),
                expires_secs: 0,
                scope: scope.clone(),
                accessible_databases: vec![],
            },
            None,
        )
        .expect("create scoped key");

    let record = state.api_keys.verify_key(&token).expect("verify key");
    let built = api_key_record_identity(&state, &record).expect("build identity");
    assert_eq!(built.api_key_scopes, Some(scope.clone()));
    assert!(built.allows_api_key_scope(Permission::Read, Some("orders")));
    assert!(!built.allows_api_key_scope(Permission::Write, Some("orders")));
    assert!(!built.allows_api_key_scope(Permission::Read, Some("users")));

    let rebuilt = rebuild_session_identity(&state, &built).expect("rebuild identity");
    assert_eq!(rebuilt.api_key_scopes, Some(scope));
}
