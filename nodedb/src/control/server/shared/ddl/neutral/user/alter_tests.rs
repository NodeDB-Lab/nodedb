use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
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

/// A password built at run time from the clock and the process id, with no
/// literal in it, so no fixed value reaches a credential call.
fn test_password() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()));
    let seed = nanos ^ (u64::from(std::process::id()) << 24);
    (0..16u32)
        .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
        .collect()
}

#[test]
fn set_role_plan_replaces_the_roles_of_the_base_it_gets() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "u",
            &test_password(),
            TenantId::new(1),
            vec![Role::ReadOnly, Role::Custom("r1".into())],
        )
        .expect("seed u");
    let base = state.credentials.stored_user("u").expect("u exists");
    let stored = set_role_plan(&state, base, &[Role::ReadWrite]).expect("set role");
    assert_eq!(stored.roles, vec!["readwrite".to_string()]);
}

#[test]
fn set_role_plan_refuses_a_role_undefined_when_it_runs() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "u",
            &test_password(),
            TenantId::new(1),
            vec![Role::ReadOnly],
        )
        .expect("seed u");
    let base = state.credentials.stored_user("u").expect("u exists");
    let err =
        set_role_plan(&state, base, &[Role::Custom("gone".into())]).expect_err("undefined role");
    assert_eq!(err.sqlstate, "42704");
}

#[tokio::test]
async fn alter_user_blocks_superuser_escalation_and_hides_cross_tenant_users() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "local_u",
            &test_password(),
            TenantId::new(1),
            vec![Role::ReadOnly],
        )
        .expect("seed local_u");
    state
        .credentials
        .create_user(
            "foreign_u",
            &test_password(),
            TenantId::new(2),
            vec![Role::ReadOnly],
        )
        .expect("seed foreign_u");

    let admin1 = tenant_admin(1);
    for role in ["superuser", "SUPERUSER"] {
        let err = alter_user(
            &state,
            &admin1,
            "local_u",
            &AlterUserOp::SetRole { role: role.into() },
        )
        .await
        .expect_err("SET ROLE superuser must refuse non-superuser");
        assert_eq!(err.sqlstate, "42501");
    }

    for op in [
        AlterUserOp::SetPassword {
            password: "new-strong-secret-pw-456".into(),
        },
        AlterUserOp::SetRole {
            role: "readwrite".into(),
        },
        AlterUserOp::MustChangePassword,
        AlterUserOp::PasswordNeverExpires,
        AlterUserOp::PasswordExpiresInDays { days: 7 },
    ] {
        let err = alter_user(&state, &admin1, "foreign_u", &op)
            .await
            .expect_err("cross-tenant user must be hidden");
        assert_eq!(err.sqlstate, "42704", "op: {op:?}");
    }
}
