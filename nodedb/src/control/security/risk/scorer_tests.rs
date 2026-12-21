use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;

fn enabled_config() -> RiskConfig {
    RiskConfig {
        enabled: true,
        ..Default::default()
    }
}

fn regular_context() -> AuthContext {
    AuthContext::from_identity(
        &AuthenticatedIdentity::new_regular(
            1,
            "alice",
            TenantId::new(1),
            AuthMethod::ApiKey,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT]),
        ),
        "test".into(),
    )
}

#[test]
fn new_ip_triggers_until_admitted_ip_recorded() {
    let scorer = RiskScorer::new(enabled_config());
    let auth = regular_context();

    let (score1, _, signals1) = scorer.score("u1", "10.0.0.1", &auth);
    assert!(signals1.contains(&"new_ip".into()));
    assert!(score1 > 0.0);

    // Scoring alone is read-only: a retry before admission still sees `new_ip`.
    let (score2, _, signals2) = scorer.score("u1", "10.0.0.1", &auth);
    assert!(signals2.contains(&"new_ip".into()));
    assert_eq!(score2, score1);

    // Once the admission gate accepts the request, subsequent scores drop `new_ip`.
    scorer.record_admitted_ip("u1", "10.0.0.1");
    let (score3, _, signals3) = scorer.score("u1", "10.0.0.1", &auth);
    assert!(!signals3.contains(&"new_ip".into()));
    assert!(score3 < score1);
}

#[test]
fn high_privilege_triggers() {
    let scorer = RiskScorer::new(enabled_config());
    let auth = AuthContext::from_identity(
        &AuthenticatedIdentity::new_internal_service(
            1,
            "admin",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        ),
        "test".into(),
    );

    let (_, _, signals) = scorer.score("admin", "10.0.0.1", &auth);
    assert!(signals.contains(&"high_privilege".into()));
}

#[test]
fn thresholds() {
    let config = RiskConfig {
        enabled: true,
        allow_threshold: 0.1,
        deny_threshold: 0.5,
        ..Default::default()
    };
    let scorer = RiskScorer::new(config);
    let auth = regular_context();

    // First request: new_ip + device_not_trusted = 0.15 + 0.20 = 0.35 → StepUpMfa
    let (_, decision, _) = scorer.score("u1", "10.0.0.1", &auth);
    assert_eq!(decision, RiskDecision::StepUpMfa);
}

/// The default thresholds put an ordinary first request into the step-up
/// band, which is exactly why scoring must default off.
#[test]
fn default_config_is_disabled() {
    assert!(!RiskScorer::default().is_enabled());
}

#[test]
fn decide_bands_are_inclusive_at_the_edges() {
    let scorer = RiskScorer::new(enabled_config());
    assert_eq!(scorer.decide(0.3), RiskDecision::Allow);
    assert_eq!(scorer.decide(0.5), RiskDecision::StepUpMfa);
    assert_eq!(scorer.decide(0.7), RiskDecision::Deny);
    assert_eq!(scorer.decide(1.0), RiskDecision::Deny);
}
