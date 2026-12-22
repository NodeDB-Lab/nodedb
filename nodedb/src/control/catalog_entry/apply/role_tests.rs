use super::*;
use crate::control::cluster::recovery_check::integrity::verify_redb_integrity;
use crate::control::security::catalog::{StoredPermission, StoredUser};

fn stored_role(name: &str, parent: &str) -> StoredRole {
    StoredRole {
        name: name.to_string(),
        tenant_id: 1,
        parent: parent.to_string(),
        created_at: 1,
    }
}

fn stored_perm(target: &str, grantee: &str, permission: &str) -> StoredPermission {
    StoredPermission {
        target: target.to_string(),
        grantee: grantee.to_string(),
        permission: permission.to_string(),
        granted_by: "admin".to_string(),
        granted_at: 1,
    }
}

fn stored_user(user_id: u64, username: &str, role: &str) -> StoredUser {
    StoredUser {
        user_id,
        username: username.to_string(),
        tenant_id: 1,
        password_hash: String::new(),
        scram_salt: Vec::new(),
        scram_salted_password: Vec::new(),
        roles: vec![role.to_string()],
        is_superuser: false,
        is_active: true,
        is_service_account: false,
        created_at: 1,
        updated_at: 1,
        password_expires_at: 0,
        must_change_password: false,
        password_changed_at: 1,
        default_database_id: 0,
        accessible_databases: Vec::new(),
        superuser_since: 0,
    }
}

#[test]
fn delete_role_removes_role_grants_only_and_passes_integrity_on_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");

    {
        let catalog = SystemCatalog::open(&path).expect("open catalog");
        assert_eq!(
            put(&stored_role("doomed", ""), &catalog).unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(
            put(&stored_role("keeper", ""), &catalog).unwrap(),
            ApplyOutcome::Applied
        );
        catalog
            .put_user(&stored_user(1, "doomed", "readonly"))
            .expect("put user sharing role name");

        catalog
            .put_permission(&stored_perm("collection:0:1:docs", "doomed", "write"))
            .unwrap();
        catalog
            .put_permission(&stored_perm("collection:0:1:notes", "doomed", "read"))
            .unwrap();
        catalog
            .put_permission(&stored_perm("collection:0:1:docs", "keeper", "write"))
            .unwrap();
        catalog
            .put_permission(&stored_perm("collection:0:1:docs", "user:doomed", "read"))
            .unwrap();

        let outcome = delete("doomed", &catalog).expect("delete role");
        assert_eq!(outcome, ApplyOutcome::Applied);
    }

    let reopened = SystemCatalog::open(&path).expect("reopen catalog");
    let remaining = reopened.load_all_permissions().expect("load perms");
    assert_eq!(remaining.len(), 2, "unexpected permissions: {remaining:?}");
    assert!(remaining.iter().all(|p| p.grantee != "doomed"));
    assert!(remaining.iter().any(|p| p.grantee == "keeper"));
    assert!(remaining.iter().any(|p| p.grantee == "user:doomed"));

    let violations = verify_redb_integrity(&reopened);
    assert!(
        violations.is_empty(),
        "integrity violations: {violations:?}"
    );
}

#[test]
fn refused_role_drop_preserves_role_grants() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).expect("open catalog");

    assert_eq!(
        put(&stored_role("held", ""), &catalog).unwrap(),
        ApplyOutcome::Applied
    );
    catalog
        .put_user(&stored_user(1, "holder", "held"))
        .expect("put user holding role");
    catalog
        .put_permission(&stored_perm("collection:0:1:docs", "held", "write"))
        .unwrap();

    let outcome = delete("held", &catalog).expect("refused delete");
    assert!(matches!(outcome, ApplyOutcome::Refused(_)));

    let perms = catalog.load_all_permissions().expect("load perms");
    assert_eq!(perms.len(), 1);
    assert_eq!(perms[0].grantee, "held");
}

#[test]
fn put_role_refuses_cross_tenant_conflict_while_allowing_same_tenant_update() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");

    assert_eq!(
        put(&stored_role("analyst", ""), &catalog).unwrap(),
        ApplyOutcome::Applied
    );
    // Same-tenant parent update (ALTER ROLE SET INHERIT) applies.
    assert_eq!(
        put(&stored_role("analyst", "readonly"), &catalog).unwrap(),
        ApplyOutcome::Applied
    );
    // Different-tenant role with same name is refused cleanly.
    let mut foreign = stored_role("analyst", "");
    foreign.tenant_id = 2;
    assert!(matches!(
        put(&foreign, &catalog).unwrap(),
        ApplyOutcome::Refused(ApplyRefusal::CatalogConflict { .. })
    ));
}
