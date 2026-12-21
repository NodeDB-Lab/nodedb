use super::*;
use crate::config::auth::JwtAuthConfig;
use crate::control::security::egress::EgressPolicy;

fn claims(iat: u64, exp: u64) -> JwtClaims {
    JwtClaims {
        sub: "alice".into(),
        tenant_id: 999,
        roles: Vec::new(),
        exp,
        nbf: 0,
        iat,
        iss: String::new(),
        aud: Vec::new(),
        user_id: 1,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: std::collections::HashMap::new(),
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("test clock must be after epoch")
        .as_secs()
}

/// A native session retains `VerifiedJwtClaims` for the connection's
/// lifetime (see `native::session::request::handle_request`) and must
/// re-check `exp` on every request via this method, instead of trusting
/// the one-time check `verify_signature_and_time` ran at authentication.
/// A session whose stored claims have since expired must be rejected.
#[tokio::test]
async fn check_not_expired_rejects_claims_past_exp() {
    let registry = JwksRegistry::init(JwtAuthConfig::default(), strict())
        .await
        .expect("registry with no configured providers must still initialize");
    let now = now_secs();
    let expired = VerifiedJwtClaims::new_for_test(claims(now - 2_000, now - 1_000));

    assert_eq!(registry.check_not_expired(&expired), Err(JwtError::Expired));
}

/// A session whose stored claims have not expired keeps passing the
/// check request after request — no regression of the claim-enrichment
/// path this check now gates.
#[tokio::test]
async fn check_not_expired_accepts_claims_before_exp() {
    let registry = JwksRegistry::init(JwtAuthConfig::default(), strict())
        .await
        .expect("registry with no configured providers must still initialize");
    let now = now_secs();
    let valid = VerifiedJwtClaims::new_for_test(claims(now - 10, now + 3_600));

    assert_eq!(registry.check_not_expired(&valid), Ok(()));
}

/// Parse an `[auth.jwt]` section exactly as the server-config loader does,
/// so these tests prove the knobs travel from a config file into the
/// verification pipeline — not merely that a hand-built struct works.
fn config_from_toml(body: &str) -> JwtAuthConfig {
    let parsed: JwtAuthConfig =
        toml::from_str(body).expect("the [auth.jwt] section must deserialize");
    parsed
        .validate(&EgressPolicy::strict())
        .expect("the section must be valid");
    parsed
}

fn strict() -> std::sync::Arc<EgressPolicy> {
    std::sync::Arc::new(EgressPolicy::strict())
}

fn claims_with_extra(pairs: &[(&str, serde_json::Value)]) -> JwtClaims {
    let mut claims = claims(1, 9_999_999_999);
    for (key, value) in pairs {
        claims.extra.insert((*key).to_owned(), value.clone());
    }
    claims
}

/// The assertion that would have caught the original defect: a
/// `status_claim` / `blocked_statuses` pair supplied through server config
/// must actually reject a token carrying a blocked value.
#[tokio::test]
async fn blocked_status_from_server_config_rejects_the_token() {
    let registry = JwksRegistry::init(
        config_from_toml(
            r#"
        status_claim = "account_status"
        blocked_statuses = ["suspended", "banned"]
        "#,
        ),
        strict(),
    )
    .await
    .expect("registry with no configured providers must still initialize");

    let mut blocked = claims_with_extra(&[("account_status", serde_json::json!("suspended"))]);
    assert_eq!(
        registry.apply_claim_policy(&mut blocked),
        Err(JwtError::BlockedStatus)
    );

    let mut allowed = claims_with_extra(&[("account_status", serde_json::json!("active"))]);
    assert_eq!(registry.apply_claim_policy(&mut allowed), Ok(()));

    // A token that never carries the claim is not blocked.
    let mut absent = claims_with_extra(&[]);
    assert_eq!(registry.apply_claim_policy(&mut absent), Ok(()));
}

/// A `[auth.jwt.claims]` table supplied through server config must move a
/// provider-named claim onto the field NodeDB reads.
#[tokio::test]
async fn claim_remap_from_server_config_reaches_the_verification_pipeline() {
    let registry = JwksRegistry::init(
        config_from_toml(
            r#"
        [claims]
        upn = "email"
        "#,
        ),
        strict(),
    )
    .await
    .expect("registry with no configured providers must still initialize");

    let mut remapped = claims_with_extra(&[("upn", serde_json::json!("alice@example.com"))]);
    assert_eq!(registry.apply_claim_policy(&mut remapped), Ok(()));
    assert_eq!(
        remapped.extra.get("email").and_then(|v| v.as_str()),
        Some("alice@example.com")
    );
}

/// Remapping runs before the status check, so an operator may block on a
/// provider claim after renaming it onto `status`.
#[tokio::test]
async fn remap_feeds_the_status_check() {
    let registry = JwksRegistry::init(
        config_from_toml(
            r#"
        status_claim = "status"
        blocked_statuses = ["deactivated"]

        [claims]
        acct_state = "status"
        "#,
        ),
        strict(),
    )
    .await
    .expect("registry with no configured providers must still initialize");

    let mut claims = claims_with_extra(&[("acct_state", serde_json::json!("deactivated"))]);
    assert_eq!(
        registry.apply_claim_policy(&mut claims),
        Err(JwtError::BlockedStatus)
    );
}

/// `check_not_expired` must apply the registry's own configured clock
/// skew — the same tolerance `verify_signature_and_time` used at
/// authentication — not a hand-rolled or zero tolerance.
/// The sweep's deadline and the per-request check apply one rule: the skew
/// keeps a just-expired token alive for both.
#[tokio::test]
async fn the_session_expiry_includes_the_configured_clock_skew() {
    let registry = JwksRegistry::init(
        JwtAuthConfig {
            clock_skew_secs: 120,
            ..JwtAuthConfig::default()
        },
        strict(),
    )
    .await
    .expect("registry with no configured providers must still initialize");
    let now = now_secs();
    let just_expired = VerifiedJwtClaims::new_for_test(claims(now - 200, now - 60));

    assert_eq!(registry.check_not_expired(&just_expired), Ok(()));
    assert!(registry.session_expiry_ms(&just_expired) > now * 1_000);
    assert_eq!(
        registry.session_expiry_ms(&just_expired),
        (now - 60 + 120 + 1) * 1_000
    );
}

#[tokio::test]
async fn check_not_expired_honors_configured_clock_skew() {
    let registry = JwksRegistry::init(
        JwtAuthConfig {
            clock_skew_secs: 120,
            ..JwtAuthConfig::default()
        },
        strict(),
    )
    .await
    .expect("registry with no configured providers must still initialize");
    let now = now_secs();
    // Expired 60s ago: within the 120s skew tolerance, so still accepted.
    let just_expired = VerifiedJwtClaims::new_for_test(claims(now - 200, now - 60));

    assert_eq!(registry.check_not_expired(&just_expired), Ok(()));
}

#[tokio::test]
async fn catalog_revocation_is_enforced_and_isolated_from_static() {
    let registry = JwksRegistry::init(JwtAuthConfig::default(), strict())
        .await
        .expect("registry with no static providers must initialize");
    let now = now_secs();
    let catalog_tok =
        VerifiedJwtClaims::new_for_test_with_catalog_provider(claims(now - 10, now + 3_600), "idp");
    let static_tok =
        VerifiedJwtClaims::new_for_test_with_provider(claims(now - 10, now + 3_600), "idp");

    // No revocation feed attached yet -> both active.
    assert_eq!(registry.check_verified_jwt_active(&catalog_tok), Ok(()));
    assert_eq!(registry.check_verified_jwt_active(&static_tok), Ok(()));

    // Fail-closed catalog feed with no successful poll yet blocks catalog only.
    registry.attach_catalog_revocation("idp", None, 60, true);
    assert_eq!(
        registry.check_verified_jwt_active(&catalog_tok),
        Err(JwtError::RevocationUnavailable)
    );
    assert_eq!(registry.check_verified_jwt_active(&static_tok), Ok(()));

    // Detaching restores catalog pass-through.
    registry.detach_catalog_revocation("idp");
    assert_eq!(registry.check_verified_jwt_active(&catalog_tok), Ok(()));
}
