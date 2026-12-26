use super::*;
use crate::types::TenantId;

fn test_claims(sub: &str, user_id: u64) -> JwtClaims {
    let mut extra = HashMap::new();
    extra.insert("email".into(), serde_json::json!("test@example.com"));
    JwtClaims {
        sub: sub.into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "test-provider".into(),
        aud: vec!["nodedb".into()],
        user_id,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    }
}

#[test]
fn jit_creates_user_on_first_auth() {
    let store = AuthUserStore::new();
    let claims = test_claims("alice", 42);
    let config = JitConfig {
        enabled: true,
        sync_claims: true,
    };

    let status =
        provision_from_jwt(&store, &claims, "test", TenantId::new(1), &config, None).unwrap();
    assert_eq!(status, AuthStatus::Active);
    assert!(store.is_active_for(1, "test", "42"));

    let user = store.get_for(1, "test", "42").unwrap();
    assert_eq!(user.username, "alice");
    assert_eq!(user.email, "test@example.com");
    assert_eq!(user.provider, "test");
}

#[test]
fn jit_disabled_doesnt_create() {
    let store = AuthUserStore::new();
    let claims = test_claims("bob", 99);
    let config = JitConfig {
        enabled: false,
        sync_claims: true,
    };

    let status =
        provision_from_jwt(&store, &claims, "test", TenantId::new(1), &config, None).unwrap();
    assert_eq!(status, AuthStatus::Active);
    assert!(store.get_for(1, "test", "99").is_none()); // Not created.
}

#[test]
fn deactivated_user_returns_suspended() {
    let store = AuthUserStore::new();
    let claims = test_claims("alice", 42);
    let config = JitConfig {
        enabled: true,
        sync_claims: true,
    };

    // First auth → create.
    provision_from_jwt(&store, &claims, "test", TenantId::new(1), &config, None).unwrap();

    // Deactivate.
    store
        .deactivate(&namespaced_auth_user_key(1, "test", "42"))
        .unwrap();

    // Second auth → returns Deactivated status.
    let status =
        provision_from_jwt(&store, &claims, "test", TenantId::new(1), &config, None).unwrap();
    assert_eq!(status, AuthStatus::Deactivated);
}

#[test]
fn claim_sync_updates_email() {
    let store = AuthUserStore::new();
    let config = JitConfig {
        enabled: true,
        sync_claims: true,
    };

    let claims1 = test_claims("alice", 42);
    provision_from_jwt(&store, &claims1, "test", TenantId::new(1), &config, None).unwrap();
    assert_eq!(
        store.get_for(1, "test", "42").unwrap().email,
        "test@example.com"
    );

    // Second auth with changed email.
    let mut claims2 = test_claims("alice", 42);
    claims2
        .extra
        .insert("email".into(), serde_json::json!("alice@new.com"));
    provision_from_jwt(&store, &claims2, "test", TenantId::new(1), &config, None).unwrap();
    assert_eq!(
        store.get_for(1, "test", "42").unwrap().email,
        "alice@new.com"
    );
}

#[test]
fn same_subject_across_tenants_and_providers_never_collides() {
    let store = AuthUserStore::new();
    let config = JitConfig {
        enabled: true,
        sync_claims: true,
    };

    let claims = test_claims("shared-sub", 0);
    provision_from_jwt(&store, &claims, "idp-a", TenantId::new(1), &config, None).unwrap();
    provision_from_jwt(&store, &claims, "idp-b", TenantId::new(1), &config, None).unwrap();
    provision_from_jwt(&store, &claims, "idp-a", TenantId::new(2), &config, None).unwrap();

    assert_eq!(store.count(), 3);

    // Deactivating (tenant 1, idp-a, shared-sub) does not block tenant 2 or idp-b.
    store
        .deactivate(&namespaced_auth_user_key(1, "idp-a", "shared-sub"))
        .unwrap();
    assert_eq!(
        provision_from_jwt(&store, &claims, "idp-a", TenantId::new(1), &config, None).unwrap(),
        AuthStatus::Deactivated
    );
    assert_eq!(
        provision_from_jwt(&store, &claims, "idp-b", TenantId::new(1), &config, None).unwrap(),
        AuthStatus::Active
    );
    assert_eq!(
        provision_from_jwt(&store, &claims, "idp-a", TenantId::new(2), &config, None).unwrap(),
        AuthStatus::Active
    );
}

#[test]
fn jit_provisioning_and_sync_fail_closed_on_pending_unknown_and_non_string_status() {
    let store = AuthUserStore::new();
    let config = JitConfig {
        enabled: true,
        sync_claims: true,
    };

    let mut pending = test_claims("bob", 101);
    pending
        .extra
        .insert("status".into(), serde_json::json!("pending_verification"));
    assert_eq!(
        provision_from_jwt(&store, &pending, "idp", TenantId::new(1), &config, None).unwrap(),
        AuthStatus::PendingVerification
    );
    assert!(!store.is_active_for(1, "idp", "101"));

    let mut non_string = test_claims("carol", 102);
    non_string
        .extra
        .insert("status".into(), serde_json::json!(42));
    assert_eq!(
        provision_from_jwt(&store, &non_string, "idp", TenantId::new(1), &config, None).unwrap(),
        AuthStatus::Suspended
    );
    assert!(!store.is_active_for(1, "idp", "102"));

    // Existing active user receiving unknown/non-string status via sync_claims fails closed.
    let active_claims = test_claims("dave", 103);
    assert_eq!(
        provision_from_jwt(
            &store,
            &active_claims,
            "idp",
            TenantId::new(1),
            &config,
            None
        )
        .unwrap(),
        AuthStatus::Active
    );
    let mut updated = test_claims("dave", 103);
    updated
        .extra
        .insert("status".into(), serde_json::json!("pending_deletion"));
    assert_eq!(
        provision_from_jwt(&store, &updated, "idp", TenantId::new(1), &config, None).unwrap(),
        AuthStatus::PendingDeletion
    );
    assert!(!store.is_active_for(1, "idp", "103"));
}

#[test]
fn claim_sync_never_weakens_operator_restriction() {
    let store = AuthUserStore::new();
    let config = JitConfig {
        enabled: true,
        sync_claims: true,
    };
    let key = namespaced_auth_user_key(1, "idp", "42");
    let prov = |c: &JwtClaims| {
        provision_from_jwt(&store, c, "idp", TenantId::new(1), &config, None).unwrap()
    };

    let mut initial = test_claims("alice", 42);
    initial
        .extra
        .insert("status".into(), serde_json::json!("active"));
    assert_eq!(prov(&initial), AuthStatus::Active);

    store.set_status(&key, AuthStatus::ReadOnly).unwrap();
    let mut active_claim = test_claims("alice", 42);
    active_claim
        .extra
        .insert("status".into(), serde_json::json!("active"));
    active_claim
        .extra
        .insert("email".into(), serde_json::json!("alice@new.com"));
    assert_eq!(prov(&active_claim), AuthStatus::ReadOnly);
    assert_eq!(
        store.get_status_for(1, "idp", "42"),
        Some(AuthStatus::ReadOnly)
    );
    assert_eq!(
        store.get_for(1, "idp", "42").unwrap().email,
        "alice@new.com"
    );

    store.set_status(&key, AuthStatus::Restricted).unwrap();
    let mut ro_claim = test_claims("alice", 42);
    ro_claim
        .extra
        .insert("status".into(), serde_json::json!("read_only"));
    ro_claim
        .extra
        .insert("email".into(), serde_json::json!("alice+2@new.com"));
    assert_eq!(prov(&ro_claim), AuthStatus::Restricted);
    assert_eq!(
        store.get_status_for(1, "idp", "42"),
        Some(AuthStatus::Restricted)
    );

    store.set_status(&key, AuthStatus::ReadOnly).unwrap();
    let mut restr_claim = test_claims("alice", 42);
    restr_claim
        .extra
        .insert("status".into(), serde_json::json!("restricted"));
    assert_eq!(prov(&restr_claim), AuthStatus::Restricted);
    assert_eq!(
        store.get_status_for(1, "idp", "42"),
        Some(AuthStatus::Restricted)
    );

    let mut susp_claim = test_claims("alice", 42);
    susp_claim
        .extra
        .insert("status".into(), serde_json::json!("suspended"));
    assert_eq!(prov(&susp_claim), AuthStatus::Suspended);
    assert!(!store.is_active_for(1, "idp", "42"));
}
