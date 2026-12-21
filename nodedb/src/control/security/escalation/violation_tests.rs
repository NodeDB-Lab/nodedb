use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::escalation::{EscalationConfig, EscalationEngine};
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::wal::WalManager;

/// Shared state whose escalation engine is built from `config`. Returns the
/// backing `TempDir` guard too — it must outlive the state or the WAL file
/// is removed out from under it.
fn escalating_state(config: EscalationConfig) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("construct shared state");
    let s = Arc::get_mut(&mut state).expect("state is not shared yet");
    s.escalation = EscalationEngine::new(config);
    (state, dir)
}

fn enabled(suspend: u32, ban: u32) -> EscalationConfig {
    EscalationConfig {
        enabled: true,
        suspend_after_violations: suspend,
        ban_after_suspensions: ban,
        violation_window_secs: 0,
        ..Default::default()
    }
}

fn regular(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "violator",
        crate::types::TenantId::new(1),
        AuthMethod::CleartextPassword,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT]),
    )
}

fn internal() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        99,
        "internal-service",
        crate::types::TenantId::new(1),
        vec![Role::ReadWrite],
        true,
        None,
        DatabaseSet::All,
    )
}

fn violate(state: &SharedState, identity: &AuthenticatedIdentity) {
    record_auth_violation(
        state,
        AuthViolation {
            subject: ViolationSubject::Identity(identity),
            tenant_id: Some(identity.tenant_id),
            source: "127.0.0.1:5432",
            detail: "test violation",
        },
    );
}

#[test]
fn repeated_violations_suspend_the_account() {
    let (state, _dir) = escalating_state(enabled(3, 3));
    let identity = regular(7);

    violate(&state, &identity);
    violate(&state, &identity);
    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "7"),
        None
    );

    violate(&state, &identity);
    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "7"),
        Some(AuthStatus::Suspended),
        "the verdict must land on the auth-user record the admission gate reads"
    );
    assert!(!state.auth_users.is_active_for(1, LOCAL_PROVIDER, "7"));
}

#[test]
fn repeated_suspensions_ban_the_account() {
    let (state, _dir) = escalating_state(enabled(2, 2));
    let identity = regular(8);

    violate(&state, &identity);
    violate(&state, &identity);
    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "8"),
        Some(AuthStatus::Suspended)
    );

    // An operator restores the account; it re-offends and hits the second
    // suspension, which is the ban threshold.
    state
        .auth_users
        .set_status(
            &namespaced_auth_user_key(1, LOCAL_PROVIDER, "8"),
            AuthStatus::Active,
        )
        .expect("restore the account");
    violate(&state, &identity);
    violate(&state, &identity);
    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "8"),
        Some(AuthStatus::Banned)
    );
}

#[test]
fn a_standing_verdict_does_not_climb_the_ladder() {
    let (state, _dir) = escalating_state(enabled(1, 2));
    let identity = regular(9);

    violate(&state, &identity);
    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "9"),
        Some(AuthStatus::Suspended)
    );

    // Retries against the suspension must not reach the ban rung on their
    // own — only an operator restore followed by a fresh offence does.
    for _ in 0..50 {
        violate(&state, &identity);
    }
    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "9"),
        Some(AuthStatus::Suspended)
    );
}

#[test]
fn internal_service_identities_are_never_escalated() {
    let (state, _dir) = escalating_state(enabled(1, 1));
    let identity = internal();

    for _ in 0..25 {
        violate(&state, &identity);
    }

    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "99"),
        None
    );
    assert_eq!(state.escalation.tracked_users(), 0);
}

#[test]
fn unknown_usernames_are_audited_but_never_tracked() {
    let (state, _dir) = escalating_state(enabled(1, 1));

    for _ in 0..25 {
        record_auth_violation(
            &state,
            AuthViolation {
                subject: ViolationSubject::Username("nobody"),
                tenant_id: None,
                source: "127.0.0.1:5432",
                detail: "unknown user",
            },
        );
    }

    assert_eq!(
        state.escalation.tracked_users(),
        0,
        "a name matching no account must not mint tracker entries"
    );
}

#[test]
fn disabled_engine_records_the_audit_entry_only() {
    let (state, _dir) = escalating_state(EscalationConfig::default());
    let identity = regular(11);

    for _ in 0..50 {
        violate(&state, &identity);
    }

    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "11"),
        None
    );
    assert_eq!(state.escalation.tracked_users(), 0);
}

#[test]
fn escalation_is_isolated_by_tenant_and_provider() {
    let (state, _dir) = escalating_state(enabled(1, 3));
    let local_t1 = regular(7);
    let oidc_t1 = AuthenticatedIdentity::new_regular(
        7,
        "violator",
        TenantId::new(1),
        AuthMethod::OidcBearer,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT]),
    )
    .with_auth_provider("https://idp.example.com");

    violate(&state, &local_t1);

    assert_eq!(
        state.auth_users.get_status_for(1, LOCAL_PROVIDER, "7"),
        Some(AuthStatus::Suspended)
    );
    assert_eq!(
        state.auth_users.get_status_for(2, LOCAL_PROVIDER, "7"),
        None
    );
    assert_eq!(
        state
            .auth_users
            .get_status_for(1, "https://idp.example.com", "7"),
        None
    );

    violate(&state, &oidc_t1);
    assert_eq!(
        state
            .auth_users
            .get_status_for(1, "https://idp.example.com", "7"),
        Some(AuthStatus::Suspended)
    );
    assert_eq!(
        state.auth_users.get_status_for(2, LOCAL_PROVIDER, "7"),
        None
    );
}
