use crate::control::security::conditional::GrantCondition;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::jwt::JwtClaims;
use crate::control::security::metering::quota::QuotaManager;
use crate::control::security::risk::{RiskConfig, RiskScorer, STEP_UP_REQUIRED};
use crate::control::security::scope::grant::{ScopeGrantParams, ScopeGrantStore};
use crate::types::TenantId;
use std::collections::HashMap;

use super::*;

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

fn test_claims(is_superuser: bool) -> JwtClaims {
    JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["superuser".into(), "readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser,
        extra: HashMap::new(),
    }
}

#[test]
fn session_database_wins_over_identity_default() {
    let mut identity = test_identity();
    identity.default_database = Some(DatabaseId::new(7));
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .with_session_database(Some(DatabaseId::new(99)))
        .build()
        .expect("build scope");

    assert_eq!(scope.database_id(), DatabaseId::new(99));
}

#[test]
fn identity_default_used_when_no_session_database() {
    let mut identity = test_identity();
    identity.default_database = Some(DatabaseId::new(7));
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert_eq!(scope.database_id(), DatabaseId::new(7));
}

#[test]
fn falls_back_to_database_default_when_neither_present() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert_eq!(scope.database_id(), DatabaseId::DEFAULT);
}

#[test]
fn auth_and_scope_database_id_always_agree_after_build() {
    let mut identity = test_identity();
    identity.default_database = Some(DatabaseId::new(3));
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert_eq!(scope.auth().database_id, Some(scope.database_id()));
}

#[test]
fn rebind_database_restamps_both_fields_together() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope")
        .rebind_database(DatabaseId::new(55));

    assert_eq!(scope.database_id(), DatabaseId::new(55));
    assert_eq!(scope.auth().database_id, Some(DatabaseId::new(55)));
}

#[test]
fn scope_enrichment_runs_during_build() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);
    grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "42",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .unwrap();

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert_eq!(
        scope.auth().metadata.get("scope_status.pro:all"),
        Some(&nodedb_types::Value::String("active".into()))
    );
}

#[test]
fn quota_metadata_present_after_build_for_held_scope_with_quota() {
    use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};

    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "42",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .unwrap();
    quotas
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 100,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    // `build()` reads quota state on the wall clock, and a quota period
    // rolls over lazily on access — so seed the usage on that same clock,
    // or the read lands past the period end and reports a fresh allowance.
    quotas.record_usage(
        "pro:all",
        "42",
        10,
        crate::control::security::time::now_secs(),
    );
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert_eq!(
        scope.auth().metadata.get("quota_remaining.pro:all"),
        Some(&nodedb_types::Value::Integer(90))
    );
    assert_eq!(
        scope.auth().metadata.get("quota_pct.pro:all"),
        Some(&nodedb_types::Value::Float(0.1))
    );
}

#[test]
fn superuser_authority_is_not_forgeable_via_verified_jwt() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);
    let claims = test_claims(true);
    let verified = VerifiedJwtClaims::new_for_test(claims);

    let scope = RequestAuthScope::builder(&identity, stores)
        .with_verified_jwt(&verified)
        .build()
        .expect("build scope");

    assert!(!scope.auth().is_superuser());
    assert_eq!(scope.auth().roles, vec!["readwrite"]);
}

#[test]
fn adopted_auth_context_is_restamped_with_scope_database() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);
    // Simulate a pooled session's cached `AuthContext`, resolved for a
    // different database than the one this request is scoped to.
    let mut pooled = AuthContext::from_identity(&identity, "s_pooled".into());
    pooled.database_id = Some(DatabaseId::new(1));
    pooled.email = Some("pooled@example.com".into());

    let scope = RequestAuthScope::builder(&identity, stores)
        .with_session_database(Some(DatabaseId::new(2)))
        .with_adopted_auth_context(pooled)
        .build()
        .expect("build scope");

    // The adopted identity detail survives...
    assert_eq!(scope.auth().email, Some("pooled@example.com".into()));
    // ...but database_id is re-stamped to this request's scope, in
    // lockstep on both fields, not the value baked into the pooled
    // context at handle-creation time.
    assert_eq!(scope.database_id(), DatabaseId::new(2));
    assert_eq!(scope.auth().database_id, Some(DatabaseId::new(2)));
}

#[test]
fn adopted_auth_context_still_runs_scope_enrichment() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);
    grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "42",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .unwrap();
    let pooled = AuthContext::from_identity(&identity, "s_pooled".into());

    let scope = RequestAuthScope::builder(&identity, stores)
        .with_adopted_auth_context(pooled)
        .build()
        .expect("build scope");

    assert_eq!(
        scope.auth().metadata.get("scope_status.pro:all"),
        Some(&nodedb_types::Value::String("active".into()))
    );
}

// ── Conditional grants ──────────────────────────────────────────────

fn conditional_grant(grants: &ScopeGrantStore, conditions: Vec<GrantCondition>) {
    grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "42",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions,
        })
        .expect("grant");
}

/// The hook: an IP-restricted grant reaches `build` through the same
/// peer address risk scoring uses, and applies only from that network.
#[test]
fn ip_restricted_grant_applies_only_from_its_network() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    conditional_grant(
        &grants,
        vec![GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into()],
        }],
    );
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let inside = RequestAuthScope::builder(&identity, stores)
        .build_for_client("10.0.0.1:5432")
        .expect("build client scope")
        .into_resolved_scope();
    assert_eq!(
        inside.auth().metadata.get("scope_status.pro:all"),
        Some(&nodedb_types::Value::String("active".into()))
    );

    let outside = RequestAuthScope::builder(&identity, stores)
        .build_for_client("203.0.113.9:5432")
        .expect("build client scope")
        .into_resolved_scope();
    assert!(
        !outside.auth().metadata.contains_key("scope_status.pro:all"),
        "a request from outside the permitted network must not get the scope"
    );
}

/// Fail closed: a transport that supplied no usable peer address cannot
/// satisfy `REQUIRE IP`, so the grant is withheld rather than applied.
#[test]
fn ip_restricted_grant_is_withheld_without_a_peer_address() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    conditional_grant(
        &grants,
        vec![GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into()],
        }],
    );
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert!(!scope.auth().metadata.contains_key("scope_status.pro:all"));
    assert_eq!(
        scope.auth().metadata.get("scope_denied.pro:all"),
        Some(&nodedb_types::Value::String(
            "client address unavailable for an IP-restricted grant".into()
        ))
    );
}

/// An MFA-conditioned grant is withheld with the same reason string the
/// risk gate uses for its step-up band.
#[test]
fn mfa_conditioned_grant_reports_the_risk_step_up_reason() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    conditional_grant(&grants, vec![GrantCondition::RequireMfa]);
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build()
        .expect("build scope");

    assert_eq!(
        scope.auth().metadata.get("scope_denied.pro:all"),
        Some(&nodedb_types::Value::String(STEP_UP_REQUIRED.to_string()))
    );
}

// ── Risk scoring ────────────────────────────────────────────────────

fn enabled_scorer(allow: f64, deny: f64) -> RiskScorer {
    RiskScorer::new(RiskConfig {
        enabled: true,
        allow_threshold: allow,
        deny_threshold: deny,
        ..Default::default()
    })
}

#[test]
fn risk_score_is_not_stamped_when_scoring_is_disabled() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = RiskScorer::default();
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build_for_client("10.0.0.1:5432")
        .expect("build client scope")
        .into_resolved_scope();

    assert_eq!(scope.auth().risk_score, None);
}

#[test]
fn risk_score_is_stamped_when_enabled_with_a_real_peer_address() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = enabled_scorer(0.3, 0.7);
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build_for_client("10.0.0.1:5432")
        .expect("build client scope")
        .into_resolved_scope();

    let score = scope
        .auth()
        .risk_score
        .expect("an enabled scorer with a real peer address must stamp a score");
    assert!(score >= 0.0);
    // Building/scoring the scope must stay read-only and must not record known_ips yet.
    let second_scope = RequestAuthScope::builder(&identity, stores)
        .build_for_client("10.0.0.1:5433")
        .expect("build second client scope")
        .into_resolved_scope();
    assert_eq!(second_scope.auth().risk_score, Some(score));
    assert_eq!(
        scope.auth().resolve_variable("risk_score"),
        Some(serde_json::json!(score)),
        "$auth.risk_score must resolve to the stamped score for RLS substitution"
    );
}

/// The configured thresholds must reach the scorer — a `RiskConfig`
/// that is constructed but never read would leave every score in the
/// allow band no matter what the operator set.
#[test]
fn configured_thresholds_reach_the_scorer() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    // Everything is denied: an allow band that ends below zero and a
    // deny band that starts at zero.
    let scorer = enabled_scorer(-1.0, 0.0);
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build_for_client("10.0.0.1:5432")
        .expect("build client scope")
        .into_resolved_scope();

    let refusal = scorer
        .refusal_for(scope.auth())
        .expect("configured deny threshold must refuse");
    assert_eq!(refusal.resource, "denied by risk policy");
}

/// A peer address that is not an address at all (the literal `"http"`
/// the HTTP query routes pass today) must not be scored as if it were
/// one — the scope stays unassessed and the gate fails closed.
#[test]
fn placeholder_peer_address_leaves_the_scope_unassessed() {
    let identity = test_identity();
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = enabled_scorer(0.3, 0.7);
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build_for_client("http")
        .expect("build client scope")
        .into_resolved_scope();

    assert_eq!(scope.auth().risk_score, None);
    assert!(scorer.refusal_for(scope.auth()).is_some());
}

#[test]
fn internal_service_identity_is_never_scored() {
    let identity = AuthenticatedIdentity::new_internal_service(
        7,
        "internal-service",
        TenantId::new(1),
        vec![],
        false,
        None,
        DatabaseSet::All,
    );
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let scorer = enabled_scorer(-1.0, 0.0);
    let stores = AuthStores::new(&grants, &quotas, &scorer);

    let scope = RequestAuthScope::builder(&identity, stores)
        .build_for_client("10.0.0.1:5432")
        .expect("build client scope")
        .into_resolved_scope();

    assert_eq!(scope.auth().risk_score, None);
}
