use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::permission::collection_target;
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("storage-info.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (dir, state)
}

fn user(id: u64, name: &str, roles: Vec<Role>, dbs: DatabaseSet) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        id,
        name,
        TenantId::new(1),
        AuthMethod::Trust,
        roles,
        None,
        dbs,
    )
}

#[test]
fn show_storage_requires_read_or_monitor_before_existence_check() {
    let (_dir, state) = test_state();
    let db = DatabaseId::DEFAULT;
    let other_db = DatabaseId::new(2);
    let tenant = TenantId::new(1);

    let coll = StoredCollection::stamped_for_test(tenant.as_u64(), "events", "alice");
    state
        .credentials
        .catalog()
        .put_collection(db, &coll)
        .expect("seed collection");
    state
        .permissions
        .set_owner("collection", db.as_u64(), tenant, "events", "alice", None)
        .expect("set owner");

    let db_set = DatabaseSet::Some(smallvec::smallvec![db]);
    let stranger = user(
        10,
        "eve",
        vec![Role::Custom("nobody".into())],
        db_set.clone(),
    );
    let ca = user(11, "ca", vec![Role::ClusterAdmin], db_set.clone());
    let wrong_db = user(
        12,
        "dbo_other",
        vec![Role::DatabaseReader(other_db)],
        db_set.clone(),
    );
    let monitor = user(13, "mon", vec![Role::Monitor], db_set.clone());
    let reader = user(14, "ro", vec![Role::ReadOnly], db_set.clone());
    let owner = user(15, "alice", vec![], db_set.clone());
    let ta = user(16, "ta", vec![Role::TenantAdmin], db_set);
    let monitor_no_db = user(
        17,
        "mon_nodb",
        vec![Role::Monitor],
        DatabaseSet::Some(smallvec::smallvec![other_db]),
    );

    // Unauthorized callers get identical 42501 on existing and missing collections.
    for caller in [&stranger, &ca, &wrong_db, &monitor_no_db] {
        for target in ["events", "nonexistent"] {
            let parts = ["SHOW", "STORAGE", "FOR", target];
            let err = handle_show_storage(&state, caller, &parts, db)
                .expect_err("unauthorized caller must be refused");
            assert_eq!(err.sqlstate, "42501");
        }
    }

    // Monitor must still be denied on _system collections.
    for sys_target in ["_system_audit", "\"_system.users\""] {
        let sys_err = handle_show_storage(
            &state,
            &monitor,
            &["SHOW", "STORAGE", "FOR", sys_target],
            db,
        )
        .expect_err("monitor cannot inspect _system collection");
        assert_eq!(sys_err.sqlstate, "42501", "target={sys_target}");
    }

    // Monitor, ReadOnly, owner, TenantAdmin, and explicit Read/Monitor grantees succeed.
    for (role_label, caller) in [
        ("monitor", &monitor),
        ("readonly", &reader),
        ("owner", &owner),
        ("tenant_admin", &ta),
    ] {
        assert!(
            handle_show_storage(&state, caller, &["SHOW", "STORAGE", "FOR", "events"], db).is_ok(),
            "{role_label} must be allowed to SHOW STORAGE"
        );
    }

    state
        .permissions
        .grant(
            &collection_target(db, tenant, "events"),
            "user:eve",
            Permission::Monitor,
            "alice",
            None,
        )
        .expect("grant monitor");
    assert!(
        handle_show_storage(&state, &stranger, &["SHOW", "STORAGE", "FOR", "events"], db).is_ok()
    );
}
