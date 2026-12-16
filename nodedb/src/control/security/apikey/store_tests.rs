use super::super::record::KeyScope;
use super::super::token::{generate_key_id, generate_secret, hash_secret, parse_token};
use super::*;
use crate::types::TenantId;

fn empty_params(username: &str, user_id: u64) -> CreateKeyParams<'_> {
    CreateKeyParams {
        username,
        user_id,
        tenant_id: TenantId::new(1),
        expires_secs: 0,
        scope: vec![],
        accessible_databases: vec![],
    }
}

#[test]
fn create_and_verify_key() {
    let store = ApiKeyStore::new();
    let token = store.create_key(empty_params("alice", 1), None).unwrap();

    // Format: ndb_<11 chars>.<43 chars> = 59 chars total.
    assert!(token.starts_with("ndb_"));
    assert_eq!(token.len(), 59);
    assert_eq!(token.chars().filter(|&c| c == '.').count(), 1);

    let record = store.verify_key(&token).unwrap();
    assert_eq!(record.username, "alice");
    assert_eq!(record.user_id, 1);
}

#[test]
fn invalid_token_rejected() {
    let store = ApiKeyStore::new();
    store.create_key(empty_params("alice", 1), None).unwrap();

    // Underscore-separated (no dot) rejected.
    assert!(store.verify_key("ndb_wrongid_wrongsecret").is_none());
    // Garbage.
    assert!(store.verify_key("garbage").is_none());
    assert!(store.verify_key("").is_none());
    // Correct prefix but invalid base64url halves.
    assert!(store.verify_key("ndb_!!!.???").is_none());
    // Missing dot separator.
    assert!(store.verify_key("ndb_nodothere").is_none());
    // Wrong prefix.
    assert!(store.verify_key("nodedb_abc.def").is_none());
}

#[test]
fn revoked_key_rejected() {
    let store = ApiKeyStore::new();
    let token = store.create_key(empty_params("alice", 1), None).unwrap();

    let (key_id, _) = parse_token(&token).unwrap();
    store.revoke_key(key_id, None).unwrap();

    assert!(store.verify_key(&token).is_none());
}

#[test]
fn key_cache_remains_usable_after_panic_while_write_locked() {
    let store = ApiKeyStore::new();
    let token = store
        .create_key(empty_params("panic-safe", 9), None)
        .expect("create key");
    let (key_id, _) = parse_token(&token).expect("parse generated token");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = store.keys.write();
        panic!("simulated interrupted API key cache update");
    }));
    assert!(outcome.is_err());
    assert!(store.verify_key(&token).is_some());
    assert!(store.revoke_key(key_id, None).expect("revoke key"));
    assert!(store.verify_key(&token).is_none());
}

#[test]
fn expired_key_rejected() {
    let store = ApiKeyStore::new();
    let key_id = generate_key_id().expect("key id");
    let secret = generate_secret().expect("secret");
    let secret_hash = hash_secret(&secret);

    let record = ApiKeyRecord {
        key_id: key_id.clone(),
        secret_hash,
        username: "bob".into(),
        user_id: 2,
        tenant_id: TenantId::new(1),
        expires_at: 1, // Unix timestamp 1 = 1970, definitely expired.
        is_revoked: false,
        created_at: 1,
        scope: vec![],
        accessible_databases: vec![],
    };

    store.keys.write().insert(key_id.clone(), record);

    let token = format!("ndb_{key_id}.{secret}");
    assert!(store.verify_key(&token).is_none());
}

#[test]
fn list_keys_for_user_filters_by_owner() {
    let store = ApiKeyStore::new();
    store.create_key(empty_params("alice", 1), None).unwrap();
    store.create_key(empty_params("alice", 1), None).unwrap();
    store.create_key(empty_params("bob", 2), None).unwrap();

    assert_eq!(store.list_keys_for_user("alice").len(), 2);
    assert_eq!(store.list_keys_for_user("bob").len(), 1);
}

#[test]
fn create_key_with_scope_records_it() {
    let store = ApiKeyStore::new();
    let scope = vec![KeyScope {
        permission: "read".into(),
        collection: "users".into(),
    }];
    let token = store
        .create_key(
            CreateKeyParams {
                username: "alice",
                user_id: 1,
                tenant_id: TenantId::new(1),
                expires_secs: 0,
                scope: scope.clone(),
                accessible_databases: vec![],
            },
            None,
        )
        .unwrap();
    let record = store.verify_key(&token).unwrap();
    assert_eq!(record.scope, scope);

    let restricted_identity =
        store.to_identity(&record, vec![Role::TenantAdmin], true, DatabaseSet::All);
    assert_eq!(restricted_identity.api_key_scopes, Some(scope));
    assert!(restricted_identity.allows_api_key_scope(
        crate::control::security::identity::Permission::Read,
        Some("users"),
    ));
    assert!(!restricted_identity.allows_api_key_scope(
        crate::control::security::identity::Permission::Write,
        Some("users"),
    ));
    assert!(!restricted_identity.allows_api_key_scope(
        crate::control::security::identity::Permission::Read,
        Some("secrets"),
    ));

    let unrestricted_token = store.create_key(empty_params("alice", 1), None).unwrap();
    let unrestricted_record = store.verify_key(&unrestricted_token).unwrap();
    let unrestricted_identity = store.to_identity(
        &unrestricted_record,
        vec![Role::ReadWrite],
        false,
        DatabaseSet::All,
    );
    assert!(unrestricted_identity.api_key_scopes.is_none());
}

#[test]
fn create_and_prepare_refuse_an_overflowing_expiry() {
    let store = ApiKeyStore::new();
    let mut params = empty_params("alice", 1);
    params.expires_secs = u64::MAX;
    assert!(store.create_key(params, None).is_err());
    let mut params = empty_params("alice", 1);
    params.expires_secs = u64::MAX;
    assert!(store.prepare_key(params).is_err());
    assert!(store.list_all_keys().is_empty());
}
