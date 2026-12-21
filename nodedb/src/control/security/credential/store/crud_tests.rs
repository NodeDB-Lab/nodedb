use super::{
    super::core::{assert_bad_request, assert_user_unchanged},
    CredentialStore,
};

use crate::control::security::identity::Role;
use crate::control::security::time::now_secs;
use crate::types::TenantId;

#[test]
fn create_user_rejects_empty_password_without_mutation() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let next_user_id = *store.next_user_id.read();

    let error = store
        .create_user(
            "empty-password",
            "",
            TenantId::new(7),
            vec![Role::ReadWrite],
        )
        .expect_err("empty passwords must be rejected");

    assert_bad_request(error);
    assert!(store.get_user("empty-password").is_none());
    assert_eq!(
        *store.next_user_id.read(),
        next_user_id,
        "rejected create must not allocate a user ID"
    );
    assert!(
        store
            .catalog()
            .get_user("empty-password")
            .expect("read catalog")
            .is_none(),
        "rejected create must not write the catalog"
    );
}

#[test]
fn update_password_rejects_empty_password_without_mutating_credential_or_policy() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_user(
            "password-user",
            "old-password",
            TenantId::new(7),
            vec![Role::ReadWrite],
        )
        .expect("create user");
    store
        .set_must_change_password("password-user", true)
        .expect("set password policy");
    let before = store
        .get_user("password-user")
        .expect("created user must exist");
    let version = store.current_version(user_id);

    let error = store
        .update_password("password-user", "")
        .expect_err("empty passwords must be rejected");

    assert_bad_request(error);
    let after = store
        .get_user("password-user")
        .expect("user must remain present");
    assert_user_unchanged(&before, &after);
    assert_eq!(store.current_version(user_id), version);
}

#[test]
fn update_password_rejects_service_account_without_password_material_or_state_change() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_service_account("api-only", TenantId::new(7), vec![Role::ReadWrite], vec![])
        .expect("create service account");
    let before = store
        .get_user("api-only")
        .expect("created service account must exist");
    let version = store.current_version(user_id);

    let error = store
        .update_password("api-only", "not-allowed")
        .expect_err("service accounts must not accept passwords");

    assert_bad_request(error);
    let after = store
        .get_user("api-only")
        .expect("service account must remain present");
    assert!(after.is_service_account);
    assert!(after.password_hash.is_empty());
    assert!(after.scram_salt.is_empty());
    assert!(after.scram_salted_password.is_empty());
    assert_user_unchanged(&before, &after);
    assert_eq!(store.current_version(user_id), version);
}

#[test]
fn update_password_clears_must_change_and_sets_changed_at() {
    let store = CredentialStore::new().expect("in-memory credential store");
    store
        .create_user("eve", "old", TenantId::new(1), vec![Role::ReadWrite])
        .expect("create user");
    store
        .set_must_change_password("eve", true)
        .expect("set password policy");

    let before = now_secs();
    store
        .update_password("eve", "new")
        .expect("update password");
    let after = now_secs();
    let record = store.get_user("eve").expect("updated user");

    assert!(!record.must_change_password);
    assert!(record.password_changed_at >= before && record.password_changed_at <= after + 1);
}
