use super::*;
use crate::control::security::conditional::GrantCondition;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
use crate::control::security::risk::STEP_UP_REQUIRED;
use crate::control::security::scope::grant::ScopeGrantParams;
use crate::types::TenantId;

fn test_ctx(user_id: &str) -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        None,
        crate::control::security::identity::DatabaseSet::Some(smallvec::smallvec![
            nodedb_types::id::DatabaseId::DEFAULT,
        ]),
    );
    let mut ctx = AuthContext::from_identity(&identity, "s_test".into());
    ctx.id = user_id.to_string();
    ctx
}

#[test]
fn quota_metadata_present_for_held_scope_with_quota() {
    let grants = ScopeGrantStore::new();
    grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "u1",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .unwrap();
    let quotas = QuotaManager::new();
    quotas
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    quotas.record_usage("pro:all", "u1", 250, 1_000);

    let mut ctx = test_ctx("u1");
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, 1_000);

    assert_eq!(
        ctx.metadata.get("quota_remaining.pro:all"),
        Some(&Value::Integer(750))
    );
    assert_eq!(
        ctx.metadata.get("quota_pct.pro:all"),
        Some(&Value::Float(0.25))
    );
}

#[test]
fn no_quota_metadata_for_scope_without_quota_definition() {
    let grants = ScopeGrantStore::new();
    grants
        .grant(ScopeGrantParams {
            scope_name: "free:all",
            grantee_type: "user",
            grantee_id: "u2",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .unwrap();
    let quotas = QuotaManager::new();

    let mut ctx = test_ctx("u2");
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, 1_000);

    assert!(!ctx.metadata.contains_key("quota_remaining.free:all"));
    assert!(!ctx.metadata.contains_key("quota_pct.free:all"));
}

/// Reading past the end of the quota period rolls it over lazily, so the
/// enriched metadata reports a fresh full allowance rather than the
/// previous period's usage.
#[test]
fn quota_metadata_reflects_lazy_period_rollover() {
    let grants = ScopeGrantStore::new();
    grants
        .grant(ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "user",
            grantee_id: "u3",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .unwrap();
    let quotas = QuotaManager::new();
    quotas
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    quotas.record_usage("pro:all", "u3", 250, 1_000);

    let mut ctx = test_ctx("u3");
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, 1_000 + 86_401);

    assert_eq!(
        ctx.metadata.get("quota_remaining.pro:all"),
        Some(&Value::Integer(1000))
    );
    assert_eq!(
        ctx.metadata.get("quota_pct.pro:all"),
        Some(&Value::Float(0.0))
    );
}

// ── Conditional grants ──────────────────────────────────────────────

/// A Thursday (the Unix epoch's weekday) at 12:00 and 20:00 UTC.
const INSIDE_BUSINESS_HOURS: u64 = 12 * 3_600;
const AFTER_BUSINESS_HOURS: u64 = 20 * 3_600;

fn grant_with(
    grants: &ScopeGrantStore,
    scope_name: &str,
    grantee_id: &str,
    conditions: Vec<GrantCondition>,
) {
    grants
        .grant(ScopeGrantParams {
            scope_name,
            grantee_type: "user",
            grantee_id,
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions,
        })
        .expect("grant");
}

#[test]
fn temporal_grant_applies_inside_its_window_only() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    grant_with(
        &grants,
        "pro:all",
        "u10",
        vec![GrantCondition::Temporal {
            start_hour: 9,
            end_hour: 17,
            days: Vec::new(),
        }],
    );

    let mut inside = test_ctx("u10");
    enrich_auth_context_with_scopes(
        &mut inside,
        &grants,
        &quotas,
        &[],
        None,
        INSIDE_BUSINESS_HOURS,
    );
    assert_eq!(
        inside.metadata.get("scope_status.pro:all"),
        Some(&Value::String("active".into()))
    );
    assert_eq!(
        inside.metadata.get("scopes"),
        Some(&Value::String("pro:all".into()))
    );

    let mut outside = test_ctx("u10");
    enrich_auth_context_with_scopes(
        &mut outside,
        &grants,
        &quotas,
        &[],
        None,
        AFTER_BUSINESS_HOURS,
    );
    assert!(
        !outside.metadata.contains_key("scope_status.pro:all"),
        "a grant outside its window must not contribute its scope"
    );
    assert!(!outside.metadata.contains_key("scopes"));
    assert_eq!(
        outside.metadata.get("scope_denied.pro:all"),
        Some(&Value::String("outside the grant's permitted hours".into()))
    );
}

#[test]
fn ip_restricted_grant_applies_only_from_the_permitted_network() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    grant_with(
        &grants,
        "ops:all",
        "u11",
        vec![GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into()],
        }],
    );

    let mut inside = test_ctx("u11");
    enrich_auth_context_with_scopes(
        &mut inside,
        &grants,
        &quotas,
        &[],
        Some("10.1.2.3"),
        INSIDE_BUSINESS_HOURS,
    );
    assert_eq!(
        inside.metadata.get("scope_status.ops:all"),
        Some(&Value::String("active".into()))
    );

    let mut elsewhere = test_ctx("u11");
    enrich_auth_context_with_scopes(
        &mut elsewhere,
        &grants,
        &quotas,
        &[],
        Some("203.0.113.9"),
        INSIDE_BUSINESS_HOURS,
    );
    assert!(!elsewhere.metadata.contains_key("scope_status.ops:all"));
}

/// The fail-closed case: no client address at all means the IP condition
/// cannot be evaluated, so the grant must be withheld rather than
/// applied unchecked.
#[test]
fn ip_restricted_grant_is_withheld_when_no_client_address_is_known() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    grant_with(
        &grants,
        "ops:all",
        "u12",
        vec![GrantCondition::RequireIp {
            allowed_cidrs: vec!["10.0.0.0/8".into()],
        }],
    );

    let mut ctx = test_ctx("u12");
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, INSIDE_BUSINESS_HOURS);

    assert!(!ctx.metadata.contains_key("scope_status.ops:all"));
    assert_eq!(
        ctx.metadata.get("scope_denied.ops:all"),
        Some(&Value::String(
            "client address unavailable for an IP-restricted grant".into()
        ))
    );
}

#[test]
fn mfa_condition_reports_the_shared_step_up_refusal() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    grant_with(
        &grants,
        "admin:all",
        "u13",
        vec![GrantCondition::RequireMfa],
    );

    let mut ctx = test_ctx("u13");
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, INSIDE_BUSINESS_HOURS);
    assert_eq!(
        ctx.metadata.get("scope_denied.admin:all"),
        Some(&Value::String(STEP_UP_REQUIRED.to_string()))
    );

    let mut verified = test_ctx("u13");
    verified
        .metadata
        .insert("mfa_verified".into(), "true".into());
    enrich_auth_context_with_scopes(
        &mut verified,
        &grants,
        &quotas,
        &[],
        None,
        INSIDE_BUSINESS_HOURS,
    );
    assert_eq!(
        verified.metadata.get("scope_status.admin:all"),
        Some(&Value::String("active".into()))
    );
}

/// A quota is only read for a scope that is actually in effect: a
/// withheld grant must not leave quota metadata behind that would make
/// `$auth.quota_remaining(...)` answer for an entitlement the request
/// never received.
#[test]
fn withheld_grant_leaves_no_quota_metadata() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    grant_with(&grants, "pro:all", "u14", vec![GrantCondition::RequireMfa]);
    quotas
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 1000,
            period_secs: 86400,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota in test");
    quotas.record_usage("pro:all", "u14", 250, INSIDE_BUSINESS_HOURS);

    let mut ctx = test_ctx("u14");
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, INSIDE_BUSINESS_HOURS);

    assert!(!ctx.metadata.contains_key("quota_remaining.pro:all"));
}

/// Claim-supplied metadata must never answer for a scope the store did
/// not grant this request — enrichment owns those keys outright.
#[test]
fn claim_supplied_scope_status_does_not_survive_enrichment() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();

    let mut ctx = test_ctx("u15");
    ctx.metadata
        .insert("scope_status.pro:all".into(), "active".into());
    ctx.metadata.insert("scopes".into(), "pro:all".into());
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, INSIDE_BUSINESS_HOURS);

    assert!(!ctx.metadata.contains_key("scope_status.pro:all"));
    assert!(!ctx.metadata.contains_key("scopes"));
}

/// The same forgery exposure as the scope-status case, for the other
/// three keys this function owns: `AuthContext::from_verified_jwt` stamps
/// `scope_expires_at.*` straight from the JWT's own `scope_expires`
/// claim, and a permanently-held or quota-less scope never gets its
/// `scope_expires_at.*` / `quota_remaining.*` / `quota_pct.*` overwritten
/// by the loop below — so a forged entry under one of those keys must be
/// cleared up front rather than surviving because nothing recomputed it.
#[test]
fn claim_supplied_expiry_and_quota_metadata_does_not_survive_enrichment() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    // "pro:all" is granted with no expiry and no quota definition, so
    // neither the expiry nor the quota branch below would overwrite a
    // forged entry for it.
    grant_with(&grants, "pro:all", "u16", Vec::new());

    let mut ctx = test_ctx("u16");
    ctx.metadata
        .insert("scope_expires_at.pro:all".into(), "9999999999".into());
    ctx.metadata
        .insert("quota_remaining.pro:all".into(), "1000000".into());
    ctx.metadata.insert("quota_pct.pro:all".into(), "0".into());
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &[], None, INSIDE_BUSINESS_HOURS);

    assert!(!ctx.metadata.contains_key("scope_expires_at.pro:all"));
    assert!(!ctx.metadata.contains_key("quota_remaining.pro:all"));
    assert!(!ctx.metadata.contains_key("quota_pct.pro:all"));
}

#[test]
fn org_inherited_scope_reports_active_status_and_expiry() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let expires_at = crate::control::security::time::now_secs() + 3_600;
    grants
        .grant(ScopeGrantParams {
            scope_name: "org:read",
            grantee_type: "org",
            grantee_id: "acme",
            granted_by: "admin",
            expires_at,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant org scope");

    let mut ctx = test_ctx("u-org-member");
    let orgs = vec!["acme".to_string()];
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &orgs, None, 1_000);

    assert_eq!(
        ctx.metadata.get("scope_status.org:read"),
        Some(&Value::String("active".into()))
    );
    assert_eq!(
        ctx.metadata.get("scope_expires_at.org:read"),
        Some(&Value::Integer(expires_at as i64))
    );
}

#[test]
fn permanent_org_grant_clears_expiry_from_expiring_direct_grant() {
    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();
    let expires_at = crate::control::security::time::now_secs() + 3_600;
    grants
        .grant(ScopeGrantParams {
            scope_name: "dual:scope",
            grantee_type: "user",
            grantee_id: "u-dual",
            granted_by: "admin",
            expires_at,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant direct");
    grants
        .grant(ScopeGrantParams {
            scope_name: "dual:scope",
            grantee_type: "org",
            grantee_id: "acme",
            granted_by: "admin",
            expires_at: 0,
            grace_period_secs: 0,
            on_expire_action: "",
            conditions: Vec::new(),
        })
        .expect("grant permanent org");

    let mut ctx = test_ctx("u-dual");
    let orgs = vec!["acme".to_string()];
    enrich_auth_context_with_scopes(&mut ctx, &grants, &quotas, &orgs, None, 1_000);

    assert_eq!(
        ctx.metadata.get("scope_status.dual:scope"),
        Some(&Value::String("active".into()))
    );
    assert!(!ctx.metadata.contains_key("scope_expires_at.dual:scope"));
}
