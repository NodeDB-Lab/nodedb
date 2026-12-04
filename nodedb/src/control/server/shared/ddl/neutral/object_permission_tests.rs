// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::config::auth::DdlAuthorizationMode;
use crate::control::security::catalog::StoredMaterializedView;
use crate::control::security::identity::{
    AuthMethod, AuthenticatedIdentity, CatalogPrincipal, DatabaseSet, Permission, Role,
};
use crate::control::security::permission::tenant_target;
use crate::event::streaming_mv::types::StreamingMvDef;
use crate::wal::WalManager;

const DB_DEFAULT: DatabaseId = DatabaseId::DEFAULT;
const T1: TenantId = TenantId::new(1);

fn make_state(mode: DdlAuthorizationMode) -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("object-perm-test.wal")).expect("open WAL"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    Arc::get_mut(&mut state)
        .expect("unique Arc")
        .set_ddl_authorization_for_test(mode);
    (dir, state)
}

fn user(user_id: u64, username: &str, roles: Vec<Role>, dbs: DatabaseSet) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(user_id, username, T1, AuthMethod::Trust, roles, None, dbs)
}

fn rw_user(user_id: u64, username: &str) -> AuthenticatedIdentity {
    user(
        user_id,
        username,
        vec![Role::ReadWrite],
        AuthenticatedIdentity::default_database_set(false),
    )
}

fn tenant_admin(user_id: u64, username: &str) -> AuthenticatedIdentity {
    user(
        user_id,
        username,
        vec![Role::TenantAdmin],
        AuthenticatedIdentity::default_database_set(false),
    )
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::from_catalog_principal(CatalogPrincipal {
        user_id: 1,
        username: "nodedb".to_string(),
        tenant_id: T1,
        auth_method: AuthMethod::Trust,
        roles: vec![Role::Superuser],
        is_superuser: true,
        default_database: None,
        accessible_databases: DatabaseSet::All,
    })
}

fn seed_periodic_mv(state: &SharedState, name: &str, owner: &str) {
    let view = StoredMaterializedView {
        database_id: DB_DEFAULT.as_u64(),
        tenant_id: T1.as_u64(),
        name: name.to_string(),
        source: "orders".to_string(),
        query_sql: "SELECT * FROM orders".to_string(),
        refresh_mode: "MANUAL".to_string(),
        owner: owner.to_string(),
        created_at: 1,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    state
        .credentials
        .catalog()
        .put_materialized_view(&view)
        .expect("put_materialized_view");
    state
        .permissions
        .set_owner(
            object_type::MATERIALIZED_VIEW,
            DB_DEFAULT.as_u64(),
            T1,
            name,
            owner,
            None,
        )
        .expect("set periodic mv owner");
}

fn seed_streaming_mv(state: &SharedState, name: &str, owner: &str) {
    state.mv_registry.register(StreamingMvDef {
        database_id: DB_DEFAULT,
        tenant_id: T1.as_u64(),
        name: name.to_string(),
        source_stream: "orders_cdc".to_string(),
        group_by_columns: vec![],
        aggregates: vec![],
        filter_expr: None,
        owner: owner.to_string(),
        created_at: 1,
    });
    state
        .permissions
        .set_owner(
            object_type::STREAMING_MATERIALIZED_VIEW,
            DB_DEFAULT.as_u64(),
            T1,
            name,
            owner,
            None,
        )
        .expect("set streaming mv owner");
}

fn assert_denied(res: Result<(), DdlError>, expected_substring: &str) {
    let err = res.expect_err("expected 42501 refusal");
    assert_eq!(err.sqlstate, "42501", "unexpected sqlstate: {err:?}");
    assert!(
        err.message.contains(expected_substring),
        "expected message containing '{expected_substring}', got '{}'",
        err.message
    );
}

#[test]
fn open_mode_permits_all_ddl_without_grants() {
    let (_dir, state) = make_state(DdlAuthorizationMode::Open);
    let alice = rw_user(10, "alice");
    assert!(require_create_permission(&state, &alice, DB_DEFAULT, "collections").is_ok());
    assert!(require_owner_or_admin(&state, &alice, DB_DEFAULT, "coll", "alter").is_ok());
    assert!(require_drop_materialized_view(&state, &alice, DB_DEFAULT, "mv", "drop").is_ok());
    assert!(require_tenant_wide(&state, &alice, DB_DEFAULT, "manage sequences").is_ok());
}

#[test]
fn tenant_admin_mode_denies_owners_and_explicit_grants() {
    let (_dir, state) = make_state(DdlAuthorizationMode::TenantAdmin);
    let alice = rw_user(10, "alice");
    let admin = tenant_admin(20, "admin");
    let root = superuser();

    state
        .permissions
        .set_owner(
            object_type::COLLECTION,
            DB_DEFAULT.as_u64(),
            T1,
            "owned_coll",
            "alice",
            None,
        )
        .expect("set owner");
    seed_periodic_mv(&state, "mv_periodic", "alice");
    seed_streaming_mv(&state, "mv_stream", "alice");
    state
        .permissions
        .grant(
            &collection_target(DB_DEFAULT, T1, "owned_coll"),
            "user:alice",
            Permission::Alter,
            "nodedb",
            None,
        )
        .expect("grant alter");

    assert_denied(
        require_create_permission(&state, &alice, DB_DEFAULT, "collections"),
        "tenant_admin",
    );
    assert_denied(
        require_owner_or_admin(
            &state,
            &alice,
            DB_DEFAULT,
            "owned_coll",
            "alter collections",
        ),
        "tenant_admin",
    );
    assert_denied(
        require_drop_materialized_view(&state, &alice, DB_DEFAULT, "mv_periodic", "drop mvs"),
        "tenant_admin",
    );
    assert_denied(
        require_drop_materialized_view(&state, &alice, DB_DEFAULT, "mv_stream", "drop mvs"),
        "tenant_admin",
    );
    assert_denied(
        require_tenant_wide(&state, &alice, DB_DEFAULT, "create sequences"),
        "tenant_admin",
    );

    for caller in [&admin, &root] {
        assert!(require_create_permission(&state, caller, DB_DEFAULT, "collections").is_ok());
        assert!(require_owner_or_admin(&state, caller, DB_DEFAULT, "owned_coll", "alter").is_ok());
        assert!(
            require_drop_materialized_view(&state, caller, DB_DEFAULT, "mv_periodic", "drop")
                .is_ok()
        );
        assert!(
            require_drop_materialized_view(&state, caller, DB_DEFAULT, "mv_stream", "drop").is_ok()
        );
        assert!(require_tenant_wide(&state, caller, DB_DEFAULT, "create sequences").is_ok());
    }
}

#[test]
fn permission_mode_checks_grants_and_database_boundaries() {
    let (_dir, state) = make_state(DdlAuthorizationMode::Permission);
    let alice = rw_user(10, "alice");
    let db2 = DatabaseId::new(2);
    let db2_owner = user(
        11,
        "db2_owner",
        vec![Role::DatabaseOwner(db2)],
        DatabaseSet::Some(smallvec::smallvec![DB_DEFAULT, db2]),
    );

    assert_denied(
        require_create_permission(&state, &alice, DB_DEFAULT, "collections"),
        "Create",
    );
    assert_denied(
        require_owner_or_admin(&state, &alice, DB_DEFAULT, "items", "change constraints"),
        "Alter",
    );
    assert_denied(
        require_drop_materialized_view(
            &state,
            &alice,
            DB_DEFAULT,
            "mv1",
            "drop materialized views",
        ),
        "Drop",
    );
    assert_denied(
        require_tenant_wide(&state, &alice, DB_DEFAULT, "create sequences"),
        "Admin",
    );

    // DatabaseOwner(db2) authorizes db2 ONLY, never default DB.
    assert!(require_create_permission(&state, &db2_owner, db2, "collections").is_ok());
    assert!(require_tenant_wide(&state, &db2_owner, db2, "create sequences").is_ok());
    assert_denied(
        require_create_permission(&state, &db2_owner, DB_DEFAULT, "collections"),
        "Create",
    );
    assert_denied(
        require_tenant_wide(&state, &db2_owner, DB_DEFAULT, "create sequences"),
        "Admin",
    );

    // Explicit grants satisfy the exact requested action.
    state
        .credentials
        .catalog()
        .put_database_grant(DB_DEFAULT, alice.user_id, "CREATE_COLLECTION")
        .expect("put_database_grant");
    assert!(require_create_permission(&state, &alice, DB_DEFAULT, "collections").is_ok());
    assert_denied(
        require_create_permission(&state, &alice, db2, "collections"),
        "Create",
    );

    let target = collection_target(DB_DEFAULT, T1, "items");
    state
        .permissions
        .grant(&target, "user:alice", Permission::Alter, "nodedb", None)
        .expect("grant alter");
    assert!(require_owner_or_admin(&state, &alice, DB_DEFAULT, "items", "change").is_ok());
    assert_denied(
        require_drop_materialized_view(&state, &alice, DB_DEFAULT, "items", "drop"),
        "Drop",
    );

    state
        .permissions
        .grant(&target, "user:alice", Permission::Drop, "nodedb", None)
        .expect("grant drop");
    assert!(require_drop_materialized_view(&state, &alice, DB_DEFAULT, "items", "drop").is_ok());

    state
        .permissions
        .grant(
            &tenant_target(T1),
            "user:alice",
            Permission::Admin,
            "nodedb",
            None,
        )
        .expect("grant tenant admin");
    assert!(require_tenant_wide(&state, &alice, DB_DEFAULT, "create sequences").is_ok());
    // Tenant-wide Admin still respects accessible_databases boundary.
    assert_denied(
        require_tenant_wide(&state, &alice, db2, "create sequences"),
        "Admin",
    );
}

#[test]
fn owner_and_mix_modes_differ_only_on_create_object() {
    for mode in [DdlAuthorizationMode::Owner, DdlAuthorizationMode::Mix] {
        let (_dir, state) = make_state(mode);
        let alice = rw_user(10, "alice");
        let bob = rw_user(11, "bob");
        let admin = tenant_admin(20, "admin");

        state
            .permissions
            .set_owner(
                object_type::COLLECTION,
                DB_DEFAULT.as_u64(),
                T1,
                "owned",
                "alice",
                None,
            )
            .expect("set collection owner");
        // Explicit ALTER / DROP grants never substitute for ownership in owner/mix.
        let target = collection_target(DB_DEFAULT, T1, "owned");
        state
            .permissions
            .grant(&target, "user:bob", Permission::Alter, "nodedb", None)
            .expect("grant alter");
        state
            .permissions
            .grant(&target, "user:bob", Permission::Drop, "nodedb", None)
            .expect("grant drop");

        if mode == DdlAuthorizationMode::Owner {
            assert!(require_create_permission(&state, &alice, DB_DEFAULT, "collections").is_ok());
        } else {
            assert_denied(
                require_create_permission(&state, &alice, DB_DEFAULT, "collections"),
                "Create",
            );
            state
                .credentials
                .catalog()
                .put_database_grant(DB_DEFAULT, alice.user_id, "CREATE_COLLECTION")
                .expect("put_database_grant");
            assert!(require_create_permission(&state, &alice, DB_DEFAULT, "collections").is_ok());
        }

        assert!(require_owner_or_admin(&state, &alice, DB_DEFAULT, "owned", "alter").is_ok());
        assert_denied(
            require_owner_or_admin(&state, &bob, DB_DEFAULT, "owned", "alter"),
            "owner",
        );
        assert_denied(
            require_tenant_wide(&state, &alice, DB_DEFAULT, "create sequences"),
            "tenant_admin",
        );
        assert!(require_tenant_wide(&state, &admin, DB_DEFAULT, "create sequences").is_ok());
    }
}

#[test]
fn drop_mv_separates_streaming_and_periodic_owners_from_same_name_collection() {
    for mode in [
        DdlAuthorizationMode::Permission,
        DdlAuthorizationMode::Owner,
        DdlAuthorizationMode::Mix,
    ] {
        let (_dir, state) = make_state(mode);
        let alice = rw_user(10, "alice");
        let bob = rw_user(11, "bob");
        let charlie = rw_user(12, "charlie");

        seed_streaming_mv(&state, "shared_mv", "alice");
        seed_periodic_mv(&state, "periodic_mv", "alice");
        // Bob owns a collection whose name matches Alice's streaming MV.
        state
            .permissions
            .set_owner(
                object_type::COLLECTION,
                DB_DEFAULT.as_u64(),
                T1,
                "shared_mv",
                "bob",
                None,
            )
            .expect("set collection owner");

        assert!(
            require_drop_materialized_view(&state, &alice, DB_DEFAULT, "shared_mv", "drop").is_ok()
        );
        assert!(
            require_drop_materialized_view(&state, &alice, DB_DEFAULT, "periodic_mv", "drop")
                .is_ok()
        );
        assert_denied(
            require_drop_materialized_view(&state, &bob, DB_DEFAULT, "shared_mv", "drop"),
            "",
        );
        assert_denied(
            require_drop_materialized_view(&state, &bob, DB_DEFAULT, "periodic_mv", "drop"),
            "",
        );

        state
            .permissions
            .grant(
                &collection_target(DB_DEFAULT, T1, "shared_mv"),
                "user:charlie",
                Permission::Drop,
                "nodedb",
                None,
            )
            .expect("grant drop on mv");
        if mode == DdlAuthorizationMode::Permission {
            assert!(
                require_drop_materialized_view(&state, &charlie, DB_DEFAULT, "shared_mv", "drop")
                    .is_ok()
            );
        } else {
            assert_denied(
                require_drop_materialized_view(&state, &charlie, DB_DEFAULT, "shared_mv", "drop"),
                "owner",
            );
        }
    }
}
