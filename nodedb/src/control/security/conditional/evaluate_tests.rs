use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;

/// A Thursday (the Unix epoch's weekday) at 12:00 UTC.
const THURSDAY_NOON: u64 = 12 * SECS_PER_HOUR;

fn auth() -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT]),
    );
    AuthContext::from_identity(&identity, "s_cond".into())
}

#[test]
fn temporal_window_admits_inside_and_refuses_outside() {
    let cond = GrantCondition::Temporal {
        start_hour: 9,
        end_hour: 17,
        days: Vec::new(),
    };
    let ctx = auth();
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, THURSDAY_NOON).is_ok());
    let after_hours = 20 * SECS_PER_HOUR;
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, after_hours).is_err());
}

#[test]
fn temporal_window_wraps_past_midnight() {
    let cond = GrantCondition::Temporal {
        start_hour: 22,
        end_hour: 6,
        days: Vec::new(),
    };
    let ctx = auth();
    let at_23 = 23 * SECS_PER_HOUR;
    let at_03 = 3 * SECS_PER_HOUR;
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, at_23).is_ok());
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, at_03).is_ok());
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, THURSDAY_NOON).is_err());
}

#[test]
fn temporal_day_selector_refuses_other_days() {
    // The epoch day is a Thursday (weekday 4).
    let cond = GrantCondition::Temporal {
        start_hour: 0,
        end_hour: 24,
        days: vec![1, 2, 3],
    };
    assert!(evaluate_conditions(&[cond], &auth(), None, THURSDAY_NOON).is_err());
}

#[test]
fn require_ip_without_a_client_address_fails_closed() {
    let cond = GrantCondition::RequireIp {
        allowed_cidrs: vec!["10.0.0.0/8".into()],
    };
    let refusal = evaluate_conditions(&[cond], &auth(), None, THURSDAY_NOON)
        .expect_err("a grant that cannot be checked must not apply");
    assert_eq!(
        refusal.resource,
        "client address unavailable for an IP-restricted grant"
    );
}

#[test]
fn require_ip_matches_only_the_configured_networks() {
    let cond = GrantCondition::RequireIp {
        allowed_cidrs: vec!["10.0.0.0/8".into()],
    };
    let ctx = auth();
    assert!(
        evaluate_conditions(
            std::slice::from_ref(&cond),
            &ctx,
            Some("10.4.5.6"),
            THURSDAY_NOON
        )
        .is_ok()
    );
    assert!(
        evaluate_conditions(
            std::slice::from_ref(&cond),
            &ctx,
            Some("192.168.1.1"),
            THURSDAY_NOON
        )
        .is_err()
    );
}

#[test]
fn require_mfa_uses_the_risk_step_up_refusal_shape() {
    let refusal = evaluate_conditions(&[GrantCondition::RequireMfa], &auth(), None, 0)
        .expect_err("no MFA marker must refuse");
    assert_eq!(refusal.resource, STEP_UP_REQUIRED);

    let mut verified = auth();
    verified
        .metadata
        .insert("mfa_verified".into(), "true".into());
    assert!(evaluate_conditions(&[GrantCondition::RequireMfa], &verified, None, 0).is_ok());
}

#[test]
fn step_up_without_an_auth_time_uses_the_same_refusal_shape() {
    let cond = GrantCondition::StepUpAuth { max_age_secs: 900 };
    let mut ctx = auth();
    ctx.auth_time = None;
    let refusal = evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, 10_000)
        .expect_err("an unknown authentication time must refuse");
    assert_eq!(refusal.resource, STEP_UP_REQUIRED);

    ctx.auth_time = Some(9_500);
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, 10_000).is_ok());
    ctx.auth_time = Some(1_000);
    assert!(evaluate_conditions(std::slice::from_ref(&cond), &ctx, None, 10_000).is_err());
}

/// `flag_is_set` accepts both a real `Value::Bool(true)` (what a provider
/// issuing a proper JSON boolean claim now produces) and the legacy
/// `Value::String("true")` every existing deployment still sends, and
/// rejects `Value::Bool(false)`, `Value::String("false")`, and a missing
/// key — accepting only one typed form would break the other.
#[test]
fn flag_is_set_accepts_both_bool_and_string_true_and_rejects_everything_else() {
    let mut ctx = auth();
    assert!(!flag_is_set(&ctx, "verified"), "missing key must be false");

    ctx.metadata
        .insert("verified".into(), nodedb_types::Value::Bool(true));
    assert!(flag_is_set(&ctx, "verified"), "Value::Bool(true) must pass");

    ctx.metadata
        .insert("verified".into(), nodedb_types::Value::Bool(false));
    assert!(
        !flag_is_set(&ctx, "verified"),
        "Value::Bool(false) must fail"
    );

    ctx.metadata.insert("verified".into(), "true".into());
    assert!(
        flag_is_set(&ctx, "verified"),
        "legacy Value::String(\"true\") must pass"
    );

    ctx.metadata.insert("verified".into(), "false".into());
    assert!(
        !flag_is_set(&ctx, "verified"),
        "Value::String(\"false\") must fail"
    );
}

#[test]
fn device_trust_requires_an_affirmative_marker() {
    let mut ctx = auth();
    assert!(evaluate_conditions(&[GrantCondition::RequireDeviceTrust], &ctx, None, 0).is_err());
    ctx.metadata.insert("device_trusted".into(), "false".into());
    assert!(evaluate_conditions(&[GrantCondition::RequireDeviceTrust], &ctx, None, 0).is_err());
    ctx.metadata.insert("device_trusted".into(), "true".into());
    assert!(evaluate_conditions(&[GrantCondition::RequireDeviceTrust], &ctx, None, 0).is_ok());
}
