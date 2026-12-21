use super::*;
use crate::types::TenantId;

fn dummy_stored_user(user_id: u64, is_superuser: bool, roles: Vec<&str>) -> StoredUser {
    StoredUser {
        user_id,
        username: format!("u_{user_id}"),
        tenant_id: 1,
        password_hash: String::new(),
        scram_salt: Vec::new(),
        scram_salted_password: Vec::new(),
        roles: roles.into_iter().map(str::to_string).collect(),
        is_superuser,
        is_active: true,
        is_service_account: false,
        created_at: 0,
        updated_at: 0,
        password_expires_at: 0,
        must_change_password: false,
        password_changed_at: 0,
        default_database_id: 0,
        accessible_databases: Vec::new(),
        superuser_since: 0,
    }
}

#[test]
fn is_own_account_matches_local_id_and_excludes_oidc_bearer() {
    let scram = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let oidc = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::OidcBearer,
        vec![Role::ReadWrite],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let internal = AuthenticatedIdentity::new_internal_service(
        42,
        "alice",
        TenantId::new(1),
        vec![Role::ReadWrite],
        false,
        None,
        AuthenticatedIdentity::default_database_set(false),
    );

    assert!(is_own_account(&scram, 42, "alice"));
    assert!(!is_own_account(&scram, 43, "alice"));
    assert!(!is_own_account(&scram, 42, "bob"));
    assert!(!is_own_account(&oidc, 42, "alice"));
    assert!(!is_own_account(&internal, 42, "alice"));
}

#[test]
fn require_superuser_for_target_blocks_tenant_admin() {
    let su_by_flag = dummy_stored_user(1, true, vec!["readwrite"]);
    let su_by_role = dummy_stored_user(2, false, vec!["SUPERUSER"]);
    let regular = dummy_stored_user(3, false, vec!["readwrite"]);

    let ta = AuthenticatedIdentity::new_regular(
        10,
        "ta",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::TenantAdmin],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(0),
        vec![Role::Superuser],
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    );

    assert_eq!(
        require_superuser_for_target(&ta, &su_by_flag, "alter")
            .expect_err("tenant admin cannot alter superuser")
            .sqlstate,
        "42501"
    );
    assert_eq!(
        require_superuser_for_target(&ta, &su_by_role, "drop")
            .expect_err("tenant admin cannot drop superuser")
            .sqlstate,
        "42501"
    );
    assert!(require_superuser_for_target(&ta, &regular, "alter").is_ok());
    assert!(require_superuser_for_target(&su, &su_by_flag, "alter").is_ok());
}

#[test]
fn require_superuser_for_role_blocks_cluster_admin_and_superuser() {
    let ta = AuthenticatedIdentity::new_regular(
        10,
        "ta",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::TenantAdmin],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let ta_and_ca = AuthenticatedIdentity::new_regular(
        11,
        "ta_ca",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::TenantAdmin, Role::ClusterAdmin],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(0),
        vec![Role::Superuser],
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    );

    for name in ["superuser", "SUPERUSER", "cluster_admin", "CLUSTER_ADMIN"] {
        let role = parse_role(name);
        for caller in [&ta, &ta_and_ca] {
            let err = require_superuser_for_role(caller, &role)
                .expect_err("non-superuser must not assign or revoke privileged role");
            assert_eq!(err.sqlstate, "42501");
        }
        assert!(require_superuser_for_role(&su, &role).is_ok());
    }
    assert!(require_superuser_for_role(&ta, &parse_role("readwrite")).is_ok());
}

#[test]
fn require_database_owner_or_higher_enforces_database_scope() {
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("auth-support.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let db2 = DatabaseId::new(2);
    let db3 = DatabaseId::new(3);
    let ta = AuthenticatedIdentity::new_regular(
        10,
        "ta",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::TenantAdmin],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let owner_db2 = AuthenticatedIdentity::new_regular(
        11,
        "owner2",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::DatabaseOwner(db2)],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let ca = AuthenticatedIdentity::new_regular(
        12,
        "ca",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ClusterAdmin],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(0),
        vec![Role::Superuser],
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    );

    assert_eq!(
        require_database_owner_or_higher(&state, &ta, Some(db2), "grant on db")
            .expect_err("bare tenant_admin denied")
            .sqlstate,
        "42501"
    );
    assert_eq!(
        require_database_owner_or_higher(&state, &owner_db2, Some(db3), "grant on db")
            .expect_err("owner of other db denied")
            .sqlstate,
        "42501"
    );
    assert_eq!(
        require_database_owner_or_higher(&state, &owner_db2, None, "grant on db")
            .expect_err("owner denied on unresolved db without leaking existence")
            .sqlstate,
        "42501"
    );
    assert!(require_database_owner_or_higher(&state, &owner_db2, Some(db2), "grant on db").is_ok());
    assert!(require_database_owner_or_higher(&state, &ca, Some(db2), "grant on db").is_ok());
    assert!(require_database_owner_or_higher(&state, &su, Some(db2), "grant on db").is_ok());
}
