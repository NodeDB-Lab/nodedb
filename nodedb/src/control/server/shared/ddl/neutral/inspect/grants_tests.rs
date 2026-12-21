use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::control::security::permission::collection_target;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("inspect-grants.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (dir, state)
}

fn user(id: u64, name: &str, tenant_id: u64, roles: Vec<Role>) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        id,
        name,
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        roles,
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

#[test]
fn show_permissions_on_collection_requires_admin_owner_tenant_admin_or_superuser() {
    let (_dir, state) = test_state();
    let tenant = TenantId::new(1);
    let db = DatabaseId::DEFAULT;
    let other_db = DatabaseId::new(2);

    state
        .permissions
        .set_owner("collection", db.as_u64(), tenant, "secrets", "alice", None)
        .expect("set owner");
    state
        .permissions
        .grant(
            &collection_target(db, tenant, "secrets"),
            "user:bob",
            Permission::Read,
            "alice",
            None,
        )
        .expect("grant bob read");
    state
        .permissions
        .grant(
            &collection_target(db, tenant, "secrets"),
            "user:carol",
            Permission::Admin,
            "alice",
            None,
        )
        .expect("grant carol admin");
    state
        .permissions
        .grant(
            &collection_target(db, tenant, "secrets"),
            "dave",
            Permission::Read,
            "alice",
            None,
        )
        .expect("grant dave role-keyed read");

    let alice = user(10, "alice", 1, vec![Role::ReadWrite]);
    let bob = user(11, "bob", 1, vec![Role::ReadOnly]);
    let carol = user(12, "carol", 1, vec![Role::Custom("sec_adm".into())]);
    let dave = user(13, "dave", 1, vec![Role::ReadOnly]);
    let ta = user(14, "ta", 1, vec![Role::TenantAdmin]);
    let wrong_db_owner = user(15, "dbo_other", 1, vec![Role::DatabaseOwner(other_db)]);
    let stranger = user(16, "eve", 1, vec![Role::Custom("nobody".into())]);
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(0),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );

    for denied in [&stranger, &bob, &wrong_db_owner] {
        let err = show_permissions(&state, denied, db, Some("secrets"), None)
            .expect_err("non-owner/non-admin must not list collection grants or owner");
        assert_eq!(err.sqlstate, "42501");

        let other_grantee = if denied.username == "bob" {
            "carol"
        } else {
            "bob"
        };
        let err_for = show_permissions(&state, denied, db, Some("secrets"), Some(other_grantee))
            .expect_err("non-owner/non-admin must not inspect another grantee on collection");
        assert_eq!(err_for.sqlstate, "42501");
    }

    // Caller inspecting only their own username on a collection is permitted
    // and does not expose the owner row.
    assert!(show_permissions(&state, &bob, db, Some("secrets"), Some("bob")).is_ok());
    let own = show_permissions(&state, &dave, db, Some("secrets"), Some("dave"))
        .expect("self grantee on collection allowed");
    let DdlResult::Rows(shaped) = &own[0] else {
        panic!("expected rows");
    };
    assert_eq!(shaped.rows.len(), 1);
    assert_eq!(
        shaped.rows[0].get("grantee").and_then(|v| v.as_str()),
        Some("dave")
    );

    // Owner, explicit Admin grantee, TenantAdmin, and Superuser succeed.
    for (role_label, allowed) in [
        ("owner", &alice),
        ("admin grantee", &carol),
        ("tenant_admin", &ta),
        ("superuser", &su),
    ] {
        assert!(
            show_permissions(&state, allowed, db, Some("secrets"), None).is_ok(),
            "{role_label} must see collection permissions"
        );
        assert!(
            show_permissions(&state, allowed, db, Some("secrets"), Some("bob")).is_ok(),
            "{role_label} must see collection permissions for bob"
        );
    }

    // Non-superuser TenantAdmin cannot inspect _system collections.
    let sys_err = show_permissions(&state, &ta, db, Some("_system.users"), None)
        .expect_err("tenant_admin must be refused on _system collection");
    assert_eq!(sys_err.sqlstate, "42501");
}
