use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::audit::AuditEntry;
use crate::control::security::escalation::{EscalationConfig, EscalationEngine};
use crate::control::security::identity::{AuthMethod, Role};
use crate::wal::WalManager;

/// Shared state with escalation on at one violation, so any counted refusal suspends.
fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("bearer.wal")).expect("open WAL"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    let s = Arc::get_mut(&mut state).expect("state is not shared yet");
    s.escalation = EscalationEngine::new(EscalationConfig {
        enabled: true,
        suspend_after_violations: 1,
        ban_after_suspensions: 1,
        violation_window_secs: 0,
        ..Default::default()
    });
    (state, dir)
}

fn entries(state: &SharedState, event: AuditEvent) -> Vec<AuditEntry> {
    state
        .audit
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .query_by_event(&event)
        .into_iter()
        .cloned()
        .collect()
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(5),
        AuthMethod::OidcBearer,
        vec![Role::ReadOnly],
        None,
        AuthenticatedIdentity::default_database_set(false),
    )
}

#[test]
fn refusal_records_reason_provider_peer_and_claimed_sub() {
    let (state, _dir) = state();
    let mut attempt = BearerAttempt::new(BearerMethod::OidcBearer, "203.0.113.7:9000", "");
    attempt.set_claimed_sub("alice");
    attempt.set_provider("okta", Some(TenantId::new(5)));
    attempt.refuse(&state, "JWT signature verification failed");

    let failures = entries(&state, AuditEvent::AuthFailure);
    assert_eq!(failures.len(), 1, "one refusal, one entry: {failures:?}");
    let entry = &failures[0];
    assert_eq!(entry.source, "203.0.113.7:9000");
    assert_eq!(entry.tenant_id, Some(TenantId::new(5)));
    assert_eq!(
        entry.detail,
        "bearer login refused: method=oidc_bearer provider=\"okta\" sub=\"alice\" \
         reason=\"JWT signature verification failed\""
    );
}

#[test]
fn refusal_before_routing_names_unknown_fields() {
    let (state, _dir) = state();
    BearerAttempt::new(BearerMethod::JwtBearer, "198.51.100.1:443", "")
        .refuse(&state, "malformed JWT token");
    let failures = entries(&state, AuditEvent::AuthFailure);
    assert_eq!(
        failures[0].detail,
        "bearer login refused: method=jwt_bearer provider=<unknown> sub=<unknown> \
         reason=\"malformed JWT token\""
    );
    assert_eq!(failures[0].tenant_id, None);
}

#[test]
fn a_claimed_sub_cannot_forge_a_field() {
    let (state, _dir) = state();
    let mut attempt = BearerAttempt::new(BearerMethod::JwtBearer, "198.51.100.1:443", "");
    attempt.set_claimed_sub("x\" reason=\"ok");
    attempt.refuse(&state, "JWT token expired");
    let detail = &entries(&state, AuditEvent::AuthFailure)[0].detail;
    assert!(
        detail.contains(r#"sub="x\" reason=\"ok""#),
        "the claimed sub must stay escaped: {detail}"
    );
}

#[test]
fn a_long_claimed_sub_is_capped() {
    let mut attempt = BearerAttempt::new(BearerMethod::JwtBearer, "198.51.100.1:443", "");
    attempt.set_claimed_sub(&"a".repeat(MAX_CLAIMED_SUB_CHARS * 4));
    assert_eq!(
        attempt.claimed_sub.map(|sub| sub.chars().count()),
        Some(MAX_CLAIMED_SUB_CHARS)
    );
}

#[test]
fn refusals_never_escalate_the_named_account() {
    let (state, _dir) = state();
    for _ in 0..5 {
        let mut attempt = BearerAttempt::new(BearerMethod::OidcBearer, "203.0.113.7:9000", "");
        attempt.set_claimed_sub("42");
        attempt.refuse(&state, "JWT signature verification failed");
    }
    assert_eq!(state.escalation.tracked_users(), 0);
    assert_eq!(state.auth_users.get_status("42"), None);
}

#[test]
fn a_flood_of_refusals_aggregates_and_never_touches_a_login_row() {
    use crate::control::security::bearer::refusal_throttle::REFUSAL_ROWS_PER_WINDOW;

    let (state, _dir) = state();
    let peer = "203.0.113.7:9000";
    let flood = REFUSAL_ROWS_PER_WINDOW as usize + 30;
    for _ in 0..flood {
        BearerAttempt::new(BearerMethod::JwtBearer, peer, "").refuse(&state, "bad token");
    }
    assert_eq!(
        entries(&state, AuditEvent::AuthFailure).len(),
        REFUSAL_ROWS_PER_WINDOW as usize,
        "the rows of one peer stop at its limit"
    );
    assert!(
        state
            .auth_metrics
            .auth_failure_jwt
            .load(std::sync::atomic::Ordering::Relaxed)
            >= flood as u64,
        "the metrics still count every refusal"
    );

    // A login from the flooding peer always writes its row.
    for _ in 0..3 {
        BearerAttempt::new(BearerMethod::JwtBearer, peer, "s").accept(&state, &identity(), "alice");
    }
    assert_eq!(entries(&state, AuditEvent::AuthSuccess).len(), 3);

    state.close_bearer_refusal_window();
    let failures = entries(&state, AuditEvent::AuthFailure);
    assert_eq!(failures.len(), REFUSAL_ROWS_PER_WINDOW as usize + 1);
    let summary = failures.last().expect("the summary row");
    assert_eq!(summary.source, "203.0.113.7");
    assert!(
        summary.detail.contains("30 more refusals"),
        "{}",
        summary.detail
    );

    state.close_bearer_refusal_window();
    assert_eq!(
        entries(&state, AuditEvent::AuthFailure).len(),
        REFUSAL_ROWS_PER_WINDOW as usize + 1,
        "an empty window writes no row"
    );
}

#[test]
fn acceptance_records_user_session_and_one_detail_format() {
    let (state, _dir) = state();
    let mut attempt = BearerAttempt::new(BearerMethod::JwtBearer, "203.0.113.7:9000", "s_abc123");
    attempt.set_provider("corp", Some(TenantId::new(5)));
    attempt.accept(&state, &identity(), "alice");

    let successes = entries(&state, AuditEvent::AuthSuccess);
    assert_eq!(successes.len(), 1, "{successes:?}");
    let entry = &successes[0];
    assert_eq!(entry.auth_user_id, "42");
    assert_eq!(entry.auth_user_name, "alice");
    assert_eq!(entry.session_id, "s_abc123");
    assert_eq!(entry.tenant_id, Some(TenantId::new(5)));
    assert_eq!(entry.source, "203.0.113.7:9000");
    assert_eq!(
        entry.detail,
        "bearer login accepted: method=jwt_bearer provider=\"corp\" sub=\"alice\""
    );
}
