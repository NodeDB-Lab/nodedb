use super::*;

#[test]
fn role_permission_mapping() {
    assert!(role_grants_permission(&Role::ReadOnly, Permission::Read));
    assert!(!role_grants_permission(&Role::ReadOnly, Permission::Write));

    assert!(role_grants_permission(&Role::ReadWrite, Permission::Read));
    assert!(role_grants_permission(&Role::ReadWrite, Permission::Write));
    assert!(!role_grants_permission(&Role::ReadWrite, Permission::Drop));

    assert!(role_grants_permission(
        &Role::TenantAdmin,
        Permission::Admin
    ));
    assert!(role_grants_permission(&Role::TenantAdmin, Permission::Drop));
}

#[test]
fn database_scoped_roles_grant_within_their_tier() {
    let db = DatabaseId::new(7);
    // Owner: full
    assert!(role_grants_permission(
        &Role::DatabaseOwner(db),
        Permission::Drop
    ));
    // Editor: read/write/create/execute, not admin/drop/alter
    assert!(role_grants_permission(
        &Role::DatabaseEditor(db),
        Permission::Write
    ));
    assert!(!role_grants_permission(
        &Role::DatabaseEditor(db),
        Permission::Drop
    ));
    // Reader: read/execute only
    assert!(role_grants_permission(
        &Role::DatabaseReader(db),
        Permission::Read
    ));
    assert!(!role_grants_permission(
        &Role::DatabaseReader(db),
        Permission::Write
    ));
}

#[test]
fn custom_role_grants_nothing_by_default() {
    let role = Role::Custom("data_scientist".into());
    for perm in [
        Permission::Read,
        Permission::Write,
        Permission::Create,
        Permission::Drop,
        Permission::Alter,
        Permission::Admin,
        Permission::Monitor,
        Permission::Execute,
    ] {
        assert!(
            !role_grants_permission(&role, perm),
            "custom role unexpectedly granted {perm:?}"
        );
    }
}

#[test]
fn database_scoped_roles_require_matching_db_and_never_grant_backup_or_tenant_wide() {
    let db_a = DatabaseId::new(7);
    let db_b = DatabaseId::new(8);
    let all_perms = [
        Permission::Read,
        Permission::Write,
        Permission::Create,
        Permission::Drop,
        Permission::Alter,
        Permission::Admin,
        Permission::Monitor,
        Permission::Execute,
        Permission::Backup,
    ];

    for role in [
        Role::DatabaseOwner(db_a),
        Role::DatabaseEditor(db_a),
        Role::DatabaseReader(db_a),
    ] {
        for perm in all_perms {
            assert!(
                !role_grants_permission_in_database(&role, perm, Some(db_b)),
                "{role:?} must not grant {perm:?} in another database"
            );
            assert!(
                !role_grants_permission_in_database(&role, perm, None),
                "{role:?} must not grant tenant-wide {perm:?}"
            );
        }
        assert!(
            !role_grants_permission_in_database(&role, Permission::Backup, Some(db_a)),
            "{role:?} must never grant Permission::Backup"
        );
        assert!(
            !role_grants_permission(&role, Permission::Backup),
            "{role:?} must never grant Permission::Backup"
        );
    }

    assert!(role_grants_permission_in_database(
        &Role::DatabaseOwner(db_a),
        Permission::Admin,
        Some(db_a)
    ));
    assert!(role_grants_permission_in_database(
        &Role::DatabaseEditor(db_a),
        Permission::Write,
        Some(db_a)
    ));
    assert!(role_grants_permission_in_database(
        &Role::DatabaseReader(db_a),
        Permission::Read,
        Some(db_a)
    ));
    assert!(role_grants_permission_in_database(
        &Role::TenantAdmin,
        Permission::Backup,
        None
    ));
}
