use super::*;

fn replicated_user(user_id: u64, username: &str) -> StoredUser {
    StoredUser {
        user_id,
        username: username.to_string(),
        tenant_id: 1,
        password_hash: String::new(),
        scram_salt: Vec::new(),
        scram_salted_password: Vec::new(),
        roles: vec!["readonly".to_string()],
        is_superuser: false,
        is_active: true,
        is_service_account: true,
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
fn replicated_put_user_persists_monotonic_next_user_id_in_redb() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");

    {
        let catalog = SystemCatalog::open(&path).expect("open catalog");
        assert_eq!(catalog.load_next_user_id().expect("initial counter"), 1);

        let outcome = put(&replicated_user(19, "replica_high"), &catalog).expect("apply user");
        assert_eq!(outcome, ApplyOutcome::Applied);
        assert_eq!(catalog.load_next_user_id().expect("advanced counter"), 20);

        // An out-of-order / lower user ID replay must not move next_user_id backward.
        let outcome = put(&replicated_user(4, "replica_low"), &catalog).expect("apply user");
        assert_eq!(outcome, ApplyOutcome::Applied);
        assert_eq!(catalog.load_next_user_id().expect("monotonic counter"), 20);
    }

    let reopened = SystemCatalog::open(&path).expect("reopen catalog");
    assert_eq!(
        reopened
            .load_next_user_id()
            .expect("counter persists across reopen"),
        20
    );
}

#[test]
fn delete_user_removes_user_grants_only_and_passes_integrity_on_reopen() {
    use crate::control::cluster::recovery_check::integrity::verify_redb_integrity;
    use crate::control::security::catalog::{StoredPermission, StoredRole};

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");

    {
        let catalog = SystemCatalog::open(&path).expect("open catalog");
        assert_eq!(
            put(&replicated_user(1, "doomed"), &catalog).expect("put doomed"),
            ApplyOutcome::Applied
        );
        assert_eq!(
            put(&replicated_user(2, "keeper"), &catalog).expect("put keeper"),
            ApplyOutcome::Applied
        );
        catalog
            .put_role(&StoredRole {
                name: "doomed".to_string(),
                tenant_id: 1,
                parent: String::new(),
                created_at: 1,
            })
            .expect("put role sharing username");

        let perm = |target: &str, grantee: &str, permission: &str| StoredPermission {
            target: target.to_string(),
            grantee: grantee.to_string(),
            permission: permission.to_string(),
            granted_by: "admin".to_string(),
            granted_at: 1,
        };
        catalog
            .put_permission(&perm("collection:0:1:docs", "user:doomed", "write"))
            .unwrap();
        catalog
            .put_permission(&perm("collection:0:1:notes", "user:doomed", "read"))
            .unwrap();
        catalog
            .put_permission(&perm("collection:0:1:docs", "user:keeper", "write"))
            .unwrap();
        catalog
            .put_permission(&perm("collection:0:1:docs", "doomed", "read"))
            .unwrap();

        delete("doomed", &catalog).expect("delete user");
    }

    let reopened = SystemCatalog::open(&path).expect("reopen catalog");
    let remaining = reopened.load_all_permissions().expect("load perms");
    assert_eq!(remaining.len(), 2, "unexpected permissions: {remaining:?}");
    assert!(remaining.iter().all(|p| p.grantee != "user:doomed"));
    assert!(remaining.iter().any(|p| p.grantee == "user:keeper"));
    assert!(remaining.iter().any(|p| p.grantee == "doomed"));

    let violations = verify_redb_integrity(&reopened);
    assert!(
        violations.is_empty(),
        "integrity violations: {violations:?}"
    );
}

#[test]
fn put_user_refuses_conflicting_identity_while_allowing_same_user_updates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");

    let original = replicated_user(10, "alice");
    assert_eq!(
        put(&original, &catalog).expect("initial put"),
        ApplyOutcome::Applied
    );

    // Same user_id + tenant_id update (ALTER USER / GRANT ROLE) applies.
    let mut altered = original.clone();
    altered.roles = vec!["readwrite".to_string()];
    assert_eq!(
        put(&altered, &catalog).expect("alter put"),
        ApplyOutcome::Applied
    );
    assert_eq!(
        catalog.get_user("alice").unwrap().unwrap().roles,
        vec!["readwrite".to_string()]
    );

    // Conflicting user_id for same username (racing CREATE USER) is refused.
    let conflicting = replicated_user(11, "alice");
    assert!(matches!(
        put(&conflicting, &catalog).expect("conflict returns Refused"),
        ApplyOutcome::Refused(ApplyRefusal::CatalogConflict { .. })
    ));
    assert_eq!(catalog.get_user("alice").unwrap().unwrap().user_id, 10);
}

/// The bootstrap superuser can have another id on this node. Its update applies.
#[test]
fn an_update_of_a_superuser_with_another_local_id_applies() {
    let catalog = SystemCatalog::open_in_memory().expect("open catalog");
    let superuser = |user_id: u64, password_hash: &str| StoredUser {
        is_superuser: true,
        roles: vec!["superuser".to_string()],
        password_hash: password_hash.to_string(),
        ..replicated_user(user_id, "nodedb")
    };
    put(&superuser(1, "old"), &catalog).expect("bootstrap row");
    let outcome = put(&superuser(7, "new"), &catalog).expect("apply");
    assert_eq!(outcome, ApplyOutcome::Applied);
    let stored = catalog.get_user("nodedb").unwrap().expect("user");
    assert_eq!((stored.user_id, stored.password_hash.as_str()), (7, "new"));

    let demoted = replicated_user(9, "nodedb");
    let outcome = put(&demoted, &catalog).expect("apply");
    assert_eq!(outcome, ApplyOutcome::Applied, "a demotion lands too");
    assert!(
        !catalog
            .get_user("nodedb")
            .unwrap()
            .expect("user")
            .is_superuser
    );
}
