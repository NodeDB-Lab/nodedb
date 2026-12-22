use super::*;
use crate::control::security::catalog::{StoredTenant, StoredUser};

fn open() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).unwrap();
    (dir, catalog)
}

#[test]
fn first_allocation_skips_reserved_slots() {
    let (_dir, catalog) = open();
    assert_eq!(catalog.allocate_tenant_id().unwrap(), FIRST_USER_TENANT_ID);
}

#[test]
fn allocations_are_strictly_increasing_and_distinct() {
    let (_dir, catalog) = open();
    let a = catalog.allocate_tenant_id().unwrap();
    let b = catalog.allocate_tenant_id().unwrap();
    let c = catalog.allocate_tenant_id().unwrap();
    assert!(a < b && b < c, "{a} {b} {c}");
}

#[test]
fn never_reuses_id_after_delete() {
    let (_dir, catalog) = open();
    let id = catalog.allocate_tenant_id().unwrap();
    catalog
        .put_tenant(&StoredTenant {
            tenant_id: id,
            name: "t".into(),
            created_at: 0,
            is_active: true,
            admin_username: String::new(),
        })
        .unwrap();
    catalog.delete_tenant(id).unwrap();
    // The dropped id must not be handed out again.
    assert!(catalog.allocate_tenant_id().unwrap() > id);
}

#[test]
fn self_heals_against_preexisting_tenants() {
    let (_dir, catalog) = open();
    // A tenant row written without ever bumping the counter (the
    // pre-fix world): insert directly so the hwm stays at 0, then
    // assert allocation still skips past the existing id.
    let bytes = zerompk::to_msgpack_vec(&StoredTenant {
        tenant_id: 500,
        name: "legacy".into(),
        created_at: 0,
        is_active: true,
        admin_username: String::new(),
    })
    .unwrap();
    let txn = catalog.db.begin_write().unwrap();
    {
        let mut t = txn.open_table(TENANTS).unwrap();
        t.insert("500", bytes.as_slice()).unwrap();
    }
    txn.commit().unwrap();
    assert!(catalog.allocate_tenant_id().unwrap() > 500);
}

#[test]
fn atomic_tenant_admin_write_advances_user_id_hwm() {
    let (_dir, catalog) = open();
    let tenant = StoredTenant {
        tenant_id: 10,
        name: "atomic".into(),
        created_at: 0,
        is_active: true,
        admin_username: "atomic_admin".into(),
    };
    let admin = StoredUser {
        user_id: 41,
        username: "atomic_admin".into(),
        tenant_id: 10,
        password_hash: String::new(),
        scram_salt: Vec::new(),
        scram_salted_password: Vec::new(),
        roles: vec!["tenant_admin".into()],
        is_superuser: false,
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
    };
    let mut mismatched_admin = admin.clone();
    mismatched_admin.tenant_id = 11;
    assert!(
        catalog
            .put_tenant_with_admin(&tenant, &mismatched_admin)
            .is_err()
    );

    catalog.put_tenant_with_admin(&tenant, &admin).unwrap();
    catalog.put_tenant_with_admin(&tenant, &admin).unwrap();

    let mut conflicting_tenant = tenant.clone();
    conflicting_tenant.tenant_id = 11;
    conflicting_tenant.name = "conflict".into();
    let mut conflicting_admin = admin.clone();
    conflicting_admin.user_id = 42;
    conflicting_admin.tenant_id = 11;
    assert!(
        catalog
            .put_tenant_with_admin(&conflicting_tenant, &conflicting_admin)
            .is_err()
    );

    assert_eq!(catalog.load_next_user_id().unwrap(), 42);
    assert_eq!(
        catalog.get_user("atomic_admin").unwrap().unwrap().tenant_id,
        10
    );
    assert!(
        catalog
            .load_all_tenants()
            .unwrap()
            .into_iter()
            .all(|stored| stored.tenant_id != 11)
    );
}

#[test]
fn put_tenant_with_explicit_id_advances_hwm() {
    let (_dir, catalog) = open();
    // An explicitly-chosen high id must push the hwm forward so a
    // later auto-allocation never collides with it.
    catalog
        .put_tenant(&StoredTenant {
            tenant_id: 10,
            name: "explicit".into(),
            created_at: 0,
            is_active: true,
            admin_username: String::new(),
        })
        .unwrap();
    assert_eq!(catalog.allocate_tenant_id().unwrap(), 11);
}

#[test]
fn allocate_refuses_overflow_at_u64_max_instead_of_wrapping_to_system_tenant() {
    let (_dir, catalog) = open();
    catalog
        .put_tenant(&StoredTenant {
            tenant_id: u64::MAX,
            name: "ceiling".into(),
            created_at: 0,
            is_active: true,
            admin_username: "ceiling_admin".into(),
        })
        .unwrap();
    let err = catalog
        .allocate_tenant_id()
        .expect_err("allocating past u64::MAX must fail");
    assert!(
        err.to_string().contains("u64::MAX"),
        "expected overflow error, got: {err}"
    );

    // Even after dropping the ceiling tenant, the monotonic HWM remains
    // u64::MAX and must keep refusing allocation instead of returning 0.
    catalog.delete_tenant(u64::MAX).unwrap();
    assert!(catalog.allocate_tenant_id().is_err());
}
