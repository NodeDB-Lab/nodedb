use super::*;

fn test_identity(roles: Vec<Role>, superuser: bool) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "test",
        TenantId::new(1),
        roles,
        superuser,
        None,
        AuthenticatedIdentity::default_database_set(superuser),
    )
}

#[test]
fn superuser_has_all_roles() {
    let id = test_identity(vec![], true);
    assert!(id.has_role(&Role::ReadOnly));
    assert!(id.has_role(&Role::TenantAdmin));
    assert!(id.has_role(&Role::Custom("anything".into())));
}

#[test]
fn readonly_only_has_readonly() {
    let id = test_identity(vec![Role::ReadOnly], false);
    assert!(id.has_role(&Role::ReadOnly));
    assert!(!id.has_role(&Role::ReadWrite));
    assert!(!id.has_role(&Role::TenantAdmin));
}

#[test]
fn superuser_can_access_any_database() {
    let id = test_identity(vec![], true);
    assert!(id.can_access_database(DatabaseId::new(99)));
}

#[test]
fn regular_user_only_default_database() {
    let id = test_identity(vec![Role::ReadOnly], false);
    assert!(id.can_access_database(DatabaseId::DEFAULT));
    assert!(!id.can_access_database(DatabaseId::new(99)));
}

#[test]
fn api_key_scope_ceiling_restricts_superuser_and_owner_permissions() {
    use crate::control::security::apikey::KeyScope;

    let unrestricted = test_identity(vec![], true);
    assert!(unrestricted.allows_api_key_scope(super::super::Permission::Write, Some("users")));

    let restricted = test_identity(vec![], true).with_api_key_scopes(vec![
        KeyScope {
            permission: "read".into(),
            collection: "users".into(),
        },
        KeyScope {
            permission: "backup".into(),
            collection: "tenant:1".into(),
        },
    ]);
    assert!(restricted.allows_api_key_scope(super::super::Permission::Read, Some("users")));
    assert!(restricted.allows_api_key_scope(super::super::Permission::Read, None));
    assert!(!restricted.allows_api_key_scope(super::super::Permission::Read, Some("orders")));
    assert!(!restricted.allows_api_key_scope(super::super::Permission::Write, Some("users")));
    assert!(restricted.allows_api_key_scope(super::super::Permission::Backup, Some("tenant:1")));
    assert!(!restricted.allows_api_key_scope(super::super::Permission::Backup, Some("tenant:2")));

    let empty_ceiling = test_identity(vec![], true).with_api_key_scopes(Vec::new());
    assert!(!empty_ceiling.allows_api_key_scope(super::super::Permission::Read, None));
}
