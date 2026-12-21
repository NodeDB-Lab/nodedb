use std::panic::{AssertUnwindSafe, catch_unwind};

use super::CredentialStore;
use crate::config::auth::Argon2Config;
use crate::control::security::catalog::{StoredUser, SystemCatalog};
use crate::control::security::credential::hash::{
    compute_scram_salted_password, generate_scram_salt, hash_password_argon2,
};
use crate::control::security::identity::Role;
use crate::types::TenantId;

fn assert_bad_request(error: crate::Error) {
    assert!(matches!(error, crate::Error::BadRequest { .. }));
}

#[test]
fn users_cache_remains_available_after_panic_while_write_locked() {
    let store = CredentialStore::new().expect("in-memory credential store");
    store
        .create_user(
            "poison-free-user",
            "correct-password",
            TenantId::new(4),
            vec![Role::ReadWrite],
        )
        .expect("create user");

    let result = catch_unwind(AssertUnwindSafe(|| {
        let _users = store.users.write();
        panic!("simulated interrupted credential cache mutation");
    }));
    assert!(result.is_err());

    assert!(store.verify_password("poison-free-user", "correct-password"));
    assert_eq!(store.list_users(), vec!["poison-free-user".to_string()]);
    store
        .add_role("poison-free-user", Role::ReadOnly)
        .expect("mutation after interrupted cache write");
}

#[test]
fn open_rejects_persisted_regular_user_with_empty_derived_credentials() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");
    let salt = generate_scram_salt().expect("generate scram salt");
    let password_hash = hash_password_argon2("", &Argon2Config::default())
        .expect("hash empty password for the seeded user");
    let stored_hash = password_hash.clone();
    let scram_salted_password = compute_scram_salted_password("", &salt);

    // Direct seeding writes a structurally valid record for
    // CredentialStore::open to validate.
    let catalog = SystemCatalog::open(&path).expect("open persistent system catalog");
    catalog
        .put_user(&StoredUser {
            user_id: 1,
            username: "legacy-empty-password".to_string(),
            tenant_id: 3,
            password_hash,
            scram_salt: salt,
            scram_salted_password,
            roles: vec![Role::ReadOnly.to_string()],
            is_superuser: false,
            is_active: true,
            is_service_account: false,
            created_at: 1,
            updated_at: 1,
            password_expires_at: 0,
            must_change_password: false,
            password_changed_at: 1,
            default_database_id: 0,
            accessible_databases: vec![],
            superuser_since: 0,
        })
        .expect("seed persisted regular user");
    drop(catalog);

    let error = match CredentialStore::open(&path) {
        Err(error) => error,
        Ok(_) => panic!("persisted empty-derived regular-user credentials must be rejected"),
    };

    match error {
        crate::Error::BadRequest { detail } => {
            assert_eq!(detail, "stored credential integrity check failed");
            assert!(
                !detail.contains(&stored_hash),
                "integrity error must not expose the persisted password hash"
            );
        }
        other => panic!("expected BadRequest, got {other:?}"),
    }
}

#[test]
fn open_rejects_persisted_regular_user_with_empty_password_hash() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).expect("open persistent system catalog");
    catalog
        .put_user(&StoredUser {
            user_id: 1,
            username: "empty-password-hash".to_string(),
            tenant_id: 3,
            password_hash: String::new(),
            scram_salt: Vec::new(),
            scram_salted_password: Vec::new(),
            roles: vec![Role::ReadOnly.to_string()],
            is_superuser: false,
            is_active: true,
            is_service_account: false,
            created_at: 1,
            updated_at: 1,
            password_expires_at: 0,
            must_change_password: false,
            password_changed_at: 1,
            default_database_id: 0,
            accessible_databases: vec![],
            superuser_since: 0,
        })
        .expect("seed regular user with empty password hash");
    drop(catalog);

    let error = match CredentialStore::open(&path) {
        Err(error) => error,
        Ok(_) => panic!("regular user with empty password hash must be rejected"),
    };

    assert_bad_request(error);
}

#[test]
fn open_allows_persisted_passwordless_service_account() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).expect("open persistent system catalog");
    catalog
        .put_user(&StoredUser {
            user_id: 1,
            username: "passwordless-service".to_string(),
            tenant_id: 3,
            password_hash: String::new(),
            scram_salt: Vec::new(),
            scram_salted_password: Vec::new(),
            roles: vec![Role::ReadOnly.to_string()],
            is_superuser: false,
            is_active: true,
            is_service_account: true,
            created_at: 1,
            updated_at: 1,
            password_expires_at: 0,
            must_change_password: false,
            password_changed_at: 1,
            default_database_id: 0,
            accessible_databases: vec![],
            superuser_since: 0,
        })
        .expect("seed persisted service account");
    drop(catalog);

    let store = CredentialStore::open(&path)
        .expect("passwordless persisted service account must be accepted");
    let account = store
        .get_user("passwordless-service")
        .expect("load persisted service account");

    assert!(account.is_service_account);
    assert!(!account.is_superuser);
    assert_eq!(account.roles, vec![Role::ReadOnly]);
    assert!(account.password_hash.is_empty());
    assert!(account.scram_salt.is_empty());
    assert!(account.scram_salted_password.is_empty());
}

#[test]
fn persistent_create_and_reload() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");

    {
        let store = CredentialStore::open(&path).expect("open credential store");
        store
            .create_user("alice", "pass123", TenantId::new(1), vec![Role::ReadWrite])
            .expect("create user");
        store
            .bootstrap_superuser("nodedb", "secret")
            .expect("bootstrap superuser");
    }

    let store = CredentialStore::open(&path).expect("reopen credential store");
    let alice = store.get_user("alice").expect("reloaded user");
    assert_eq!(alice.tenant_id, TenantId::new(1));
    assert!(alice.roles.contains(&Role::ReadWrite));
    assert!(store.verify_password("alice", "pass123"));
    assert!(
        store
            .get_user("nodedb")
            .is_some_and(|user| user.is_superuser)
    );
}

#[test]
fn dropped_user_does_not_survive_restart() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");

    {
        let store = CredentialStore::open(&path).expect("open credential store");
        store
            .create_user("bob", "pass", TenantId::new(1), vec![Role::ReadOnly])
            .expect("create user");
        assert!(store.drop_user("bob").expect("drop user"));
    }

    let store = CredentialStore::open(&path).expect("reopen credential store");
    assert!(store.get_user("bob").is_none());
    store
        .create_user("bob", "pass2", TenantId::new(1), vec![Role::ReadOnly])
        .expect("dropped username must be reusable after restart");
}

#[test]
fn persistent_role_changes_survive_restart() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");

    {
        let store = CredentialStore::open(&path).expect("open credential store");
        store
            .create_user("carol", "pass", TenantId::new(1), vec![Role::ReadOnly])
            .expect("create user");
        store.add_role("carol", Role::ReadWrite).expect("add role");
        store
            .remove_role("carol", &Role::ReadOnly)
            .expect("remove role");
    }

    let store = CredentialStore::open(&path).expect("reopen credential store");
    let carol = store.get_user("carol").expect("reloaded user");
    assert!(carol.roles.contains(&Role::ReadWrite));
    assert!(!carol.roles.contains(&Role::ReadOnly));
}

#[test]
fn persistent_password_change_survives_restart() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");

    {
        let store = CredentialStore::open(&path).expect("open credential store");
        store
            .create_user("dave", "old_pass", TenantId::new(1), vec![Role::ReadWrite])
            .expect("create user");
        store
            .update_password("dave", "new_pass")
            .expect("update password");
    }

    let store = CredentialStore::open(&path).expect("reopen credential store");
    assert!(store.verify_password("dave", "new_pass"));
    assert!(!store.verify_password("dave", "old_pass"));
}

#[test]
fn user_id_counter_persists() {
    let dir = tempfile::tempdir().expect("temporary catalog directory");
    let path = dir.path().join("system.redb");

    let first_id = {
        let store = CredentialStore::open(&path).expect("open credential store");
        let first_id = store
            .create_user("u1", "p", TenantId::new(1), vec![])
            .expect("create first user");
        store
            .create_user("u2", "p", TenantId::new(1), vec![])
            .expect("create second user");
        first_id
    };

    let store = CredentialStore::open(&path).expect("reopen credential store");
    let next_id = store
        .create_user("u3", "p", TenantId::new(1), vec![])
        .expect("create third user");
    assert!(next_id > first_id + 1);
}
