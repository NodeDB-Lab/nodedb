use super::*;

#[test]
fn role_display_roundtrip() {
    let roles = [
        Role::Superuser,
        Role::ClusterAdmin,
        Role::TenantAdmin,
        Role::ReadWrite,
        Role::ReadOnly,
        Role::Monitor,
    ];
    for role in &roles {
        let s = role.to_string();
        let parsed: Role = s.parse().unwrap();
        assert_eq!(*role, parsed);
    }
}

#[test]
fn database_role_display_roundtrip() {
    let db = DatabaseId::new(42);
    let roles = [
        Role::DatabaseOwner(db),
        Role::DatabaseEditor(db),
        Role::DatabaseReader(db),
    ];
    for role in &roles {
        let s = role.to_string();
        let parsed: Role = s.parse().unwrap();
        assert_eq!(*role, parsed, "roundtrip failed for {s}");
    }
}

#[test]
fn role_permission_mapping_cluster_admin_no_data_perms() {
    use super::super::permission::{Permission, role_grants_permission};
    for perm in [Permission::Read, Permission::Write, Permission::Admin] {
        assert!(
            !role_grants_permission(&Role::ClusterAdmin, perm),
            "ClusterAdmin must not implicitly grant {perm:?}"
        );
    }
}

#[test]
fn custom_role_falls_through() {
    let role: Role = "my_custom_role".parse().unwrap();
    assert_eq!(role, Role::Custom("my_custom_role".into()));
}

#[test]
fn database_role_with_invalid_id_falls_through_to_custom() {
    // Malformed database role tokens should not silently map to a default
    // DatabaseId — they fall through to Custom so the caller can detect
    // them with explicit comparison.
    let role: Role = "database_owner:not_a_number".parse().unwrap();
    assert_eq!(role, Role::Custom("database_owner:not_a_number".into()));
}
