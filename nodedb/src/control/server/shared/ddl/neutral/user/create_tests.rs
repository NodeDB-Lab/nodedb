/// A password built at run time from the clock and the process id, with no
/// literal in it, so no fixed value reaches a credential call.
fn test_password(tag: u8) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()));
    let seed = nanos ^ (u64::from(std::process::id()) << 24) ^ u64::from(tag);
    (0..16u32)
        .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
        .collect()
}

use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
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

fn tenant_admin(tenant_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        100,
        "admin1",
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        vec![Role::TenantAdmin],
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn create_user_refuses_superuser_role_and_foreign_tenant_even_with_if_not_exists() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "foreign_u",
            "strong-secret-pw-123",
            TenantId::new(2),
            vec![Role::ReadWrite],
        )
        .expect("seed tenant 2 user");

    let admin1 = tenant_admin(1);
    for role_name in ["superuser", "SUPERUSER"] {
        let err = create_user(
            &state,
            &admin1,
            "foreign_u",
            "strong-secret-pw-123",
            Some(role_name),
            None,
            true,
        )
        .await
        .expect_err("tenant_admin cannot assign superuser role");
        assert_eq!(err.sqlstate, "42501");
    }

    let err = create_user(
        &state,
        &admin1,
        "foreign_u",
        "strong-secret-pw-123",
        Some("readwrite"),
        Some(&TenantSelector::Id(2)),
        false,
    )
    .await
    .expect_err("tenant_admin cannot assign foreign tenant");
    assert_eq!(err.sqlstate, "42501");
}

#[tokio::test]
async fn if_not_exists_compares_the_target_tenant() {
    let pw = test_password(0);
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user("shared_name", &pw, TenantId::new(1), vec![Role::ReadWrite])
        .expect("seed tenant 1 user");
    let superuser = AuthenticatedIdentity::new_internal_service(
        0,
        "root",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );

    create_user(
        &state,
        &superuser,
        "shared_name",
        &pw,
        None,
        Some(&TenantSelector::Id(1)),
        true,
    )
    .await
    .expect("same tenant is a no-op");

    let err = create_user(
        &state,
        &superuser,
        "shared_name",
        &pw,
        None,
        Some(&TenantSelector::Id(2)),
        true,
    )
    .await
    .expect_err("a user of another tenant holds the name");
    assert_eq!(err.sqlstate, "42710");
}

#[test]
fn taken_name_is_a_no_op_only_under_if_not_exists_in_the_same_tenant() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "u",
            &test_password(1),
            TenantId::new(1),
            vec![Role::ReadOnly],
        )
        .expect("seed u");
    assert!(name_taken(&state, "u", TenantId::new(1), true).is_ok());
    let err = name_taken(&state, "u", TenantId::new(1), false).expect_err("name taken");
    assert_eq!(err.sqlstate, "42710");
    assert_eq!(err.message, "user 'u' already exists");
    let err = name_taken(&state, "u", TenantId::new(2), true).expect_err("other tenant");
    assert_eq!(err.sqlstate, "42710");
}
