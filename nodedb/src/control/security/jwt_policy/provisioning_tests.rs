use super::*;
use crate::control::security::jit::auth_user::namespaced_auth_user_key;

fn claims_with_email(email: &str) -> JwtClaims {
    let mut extra = std::collections::HashMap::new();
    extra.insert("email".to_owned(), serde_json::json!(email));
    JwtClaims {
        sub: "alice".into(),
        // Deliberately not the tenant passed in below: the record must
        // carry the provider-bound tenant, never the token's assertion.
        tenant_id: 999,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1,
        iss: "https://idp.example.com".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    }
}

fn config(jit_provisioning: bool, jit_sync_claims: bool) -> JwtAuthConfig {
    JwtAuthConfig {
        jit_provisioning,
        jit_sync_claims,
        ..JwtAuthConfig::default()
    }
}

#[test]
fn provisioning_disabled_leaves_the_store_untouched() {
    let store = AuthUserStore::new();
    provision_and_check_status(
        &store,
        None,
        &config(false, true),
        &claims_with_email("alice@example.com"),
        TenantId::new(1),
    )
    .expect("a verified token must not be refused when JIT is off");

    assert!(store.get_for(1, "https://idp.example.com", "42").is_none());
    assert_eq!(store.count(), 0);
}

#[test]
fn provisioning_enabled_creates_the_record() {
    let store = AuthUserStore::new();
    provision_and_check_status(
        &store,
        None,
        &config(true, true),
        &claims_with_email("alice@example.com"),
        TenantId::new(1),
    )
    .expect("first sight of a verified subject must provision it");

    let user = store
        .get_for(1, "https://idp.example.com", "42")
        .expect("record provisioned");
    assert_eq!(user.email, "alice@example.com");
    assert_eq!(user.provider, "https://idp.example.com");
    assert_eq!(user.tenant_id, 1);
}

/// `jit_sync_claims = true` re-applies changed claims to the stored record.
#[test]
fn claim_sync_updates_the_record_when_enabled() {
    let store = AuthUserStore::new();
    let cfg = config(true, true);
    provision_and_check_status(
        &store,
        None,
        &cfg,
        &claims_with_email("alice@example.com"),
        TenantId::new(1),
    )
    .expect("provision");
    provision_and_check_status(
        &store,
        None,
        &cfg,
        &claims_with_email("alice@new.example.com"),
        TenantId::new(1),
    )
    .expect("second request");

    assert_eq!(
        store
            .get_for(1, "https://idp.example.com", "42")
            .expect("record")
            .email,
        "alice@new.example.com"
    );
}

/// `jit_sync_claims = false` freezes the record at what it was provisioned
/// with. This is the assertion that fails if the knob is not read.
#[test]
fn claim_sync_is_skipped_when_disabled() {
    let store = AuthUserStore::new();
    let cfg = config(true, false);
    provision_and_check_status(
        &store,
        None,
        &cfg,
        &claims_with_email("alice@example.com"),
        TenantId::new(1),
    )
    .expect("provision");
    provision_and_check_status(
        &store,
        None,
        &cfg,
        &claims_with_email("alice@new.example.com"),
        TenantId::new(1),
    )
    .expect("second request");

    assert_eq!(
        store
            .get_for(1, "https://idp.example.com", "42")
            .expect("record")
            .email,
        "alice@example.com"
    );
}

#[test]
fn deactivated_account_is_refused() {
    let store = AuthUserStore::new();
    let cfg = config(true, true);
    provision_and_check_status(
        &store,
        None,
        &cfg,
        &claims_with_email("alice@example.com"),
        TenantId::new(1),
    )
    .expect("provision");
    store
        .deactivate(&namespaced_auth_user_key(
            1,
            "https://idp.example.com",
            "42",
        ))
        .expect("deactivate");

    assert!(
        provision_and_check_status(
            &store,
            None,
            &cfg,
            &claims_with_email("alice@example.com"),
            TenantId::new(1),
        )
        .is_err()
    );
    // Same subject on another tenant remains independent.
    assert!(
        provision_and_check_status(
            &store,
            None,
            &cfg,
            &claims_with_email("alice@example.com"),
            TenantId::new(2),
        )
        .is_ok()
    );
}
