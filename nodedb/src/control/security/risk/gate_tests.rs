use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::risk::config::RiskConfig;
use crate::types::TenantId;

fn context(score: Option<f64>) -> AuthContext {
    let mut ctx = AuthContext::from_identity(
        &AuthenticatedIdentity::new_regular(
            1,
            "alice",
            TenantId::new(1),
            AuthMethod::ApiKey,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT]),
        ),
        "s_gate".into(),
    );
    ctx.risk_score = score;
    ctx
}

fn enabled() -> RiskScorer {
    RiskScorer::new(RiskConfig {
        enabled: true,
        ..Default::default()
    })
}

#[test]
fn disabled_scorer_never_refuses() {
    let scorer = RiskScorer::default();
    assert!(scorer.refusal_for(&context(None)).is_none());
    assert!(scorer.refusal_for(&context(Some(0.99))).is_none());
}

#[test]
fn allow_band_proceeds() {
    assert!(enabled().refusal_for(&context(Some(0.1))).is_none());
}

#[test]
fn step_up_band_is_refused_distinctly() {
    let refusal = enabled()
        .refusal_for(&context(Some(0.5)))
        .expect("step-up band must refuse");
    assert_eq!(refusal.resource, "step-up authentication required");
}

#[test]
fn deny_band_is_refused() {
    let refusal = enabled()
        .refusal_for(&context(Some(0.9)))
        .expect("deny band must refuse");
    assert_eq!(refusal.resource, "denied by risk policy");
}

#[test]
fn missing_score_fails_closed_when_enabled() {
    let refusal = enabled()
        .refusal_for(&context(None))
        .expect("an unassessed request must not be admitted");
    assert_eq!(
        refusal.resource,
        "risk assessment unavailable for this request"
    );
}
