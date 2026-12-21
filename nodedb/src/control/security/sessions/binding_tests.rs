use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::Role;
use crate::control::server::session_auth::trust_identity;
use crate::types::TenantId;
use crate::wal::WalManager;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("t.wal")).expect("wal"));
    let (dispatcher, _) = Dispatcher::new(1, 64);
    (SharedState::new(dispatcher, wal).expect("state"), dir)
}

fn user(state: &SharedState, name: &str) -> AuthenticatedIdentity {
    state
        .credentials
        .create_user(name, "pw", TenantId::new(1), vec![Role::ReadOnly])
        .expect("create user");
    trust_identity(state, name).expect("identity")
}

fn bind(state: &SharedState, identity: &AuthenticatedIdentity) -> crate::Result<SessionBinding> {
    bind_session(
        state,
        SessionBindRequest::new(identity, "test", "127.0.0.1:1"),
    )
}

/// The revoke lands between authentication and the bind.
#[test]
fn a_bind_after_the_drop_refuses_and_leaves_no_row() {
    let (state, _dir) = state();
    let identity = user(&state, "late");
    state.credentials.drop_user("late").expect("drop");

    let refused = bind(&state, &identity);

    assert!(matches!(refused, Err(crate::Error::SessionUserDropped)));
    assert_eq!(state.session_registry.count(None), 0);
}

/// The name came back under a new id, so the old identity does not stand.
#[test]
fn a_bind_refuses_a_recreated_name() {
    let (state, _dir) = state();
    let identity = user(&state, "reborn");
    state.credentials.drop_user("reborn").expect("drop");
    user(&state, "reborn");

    assert!(matches!(
        bind(&state, &identity),
        Err(crate::Error::SessionUserDropped)
    ));
}

#[test]
fn dropping_the_binding_removes_the_row() {
    let (state, _dir) = state();
    let identity = user(&state, "brief");
    let binding = bind(&state, &identity).expect("bind");
    assert_eq!(state.session_registry.count(None), 1);
    drop(binding);
    assert_eq!(state.session_registry.count(None), 0);
}

#[test]
fn a_role_change_reaches_the_next_request() {
    let (state, _dir) = state();
    let mut identity = user(&state, "changing");
    let mut binding = bind(&state, &identity).expect("bind");
    binding
        .refresh(&state, &mut identity)
        .expect("first request");

    state
        .credentials
        .update_roles("changing", vec![Role::ReadWrite])
        .expect("update roles");
    binding
        .refresh(&state, &mut identity)
        .expect("next request");

    assert_eq!(identity.roles, vec![Role::ReadWrite]);
    assert!(binding.check().is_ok());
}

#[test]
fn a_drop_ends_the_session_and_reports_the_user_dropped_error() {
    let (state, _dir) = state();
    let mut identity = user(&state, "gone");
    let mut binding = bind(&state, &identity).expect("bind");

    state.credentials.drop_user("gone").expect("drop");

    assert!(matches!(
        binding.refresh(&state, &mut identity),
        Err(crate::Error::SessionUserDropped)
    ));
}

/// A lookup miss that no kill signal covers still ends the session.
#[test]
fn a_refresh_that_finds_no_user_signals_the_kill() {
    let (state, _dir) = state();
    let mut identity = user(&state, "absent");
    let mut binding = bind(&state, &identity).expect("bind");
    identity.username = "not-in-the-store".to_string();

    assert!(binding.refresh(&state, &mut identity).is_err());
    assert_eq!(*binding.kill_signal().borrow(), KillReason::UserDropped);
}

fn shown_statement(state: &SharedState, binding: &SessionBinding) -> Option<String> {
    state
        .session_registry
        .list_all()
        .into_iter()
        .find(|session| session.session_id == binding.session_id())
        .and_then(|session| session.current_statement_digest)
}

#[test]
fn show_sessions_never_shows_a_secret_the_audit_text_redacts() {
    let (state, _dir) = state();
    let identity = user(&state, "shown");
    let binding = bind(&state, &identity).expect("bind");

    binding.set_statement_text("SELECT 1");
    assert_eq!(
        shown_statement(&state, &binding).as_deref(),
        Some("SELECT 1")
    );

    binding.set_statement_text("ALTER USER shown SET PASSWORD 'hidden-pw'");
    let single = shown_statement(&state, &binding).expect("a statement shows");
    assert!(!single.contains("hidden-pw"), "{single}");

    binding.set_statement_text("SELECT 1; ALTER USER shown SET PASSWORD 'hidden-pw'");
    let several = shown_statement(&state, &binding).expect("a label shows");
    assert_eq!(several, "multi_statement");

    binding.clear_statement();
    assert_eq!(shown_statement(&state, &binding), None);
}

#[test]
fn the_session_row_carries_the_identitys_token_expiry() {
    let (state, _dir) = state();
    let identity = user(&state, "bearer").with_token_expiry_ms(1);
    let _binding = bind(&state, &identity).expect("bind");

    let sweep = state.session_registry.sweep_snapshot();
    assert_eq!(sweep[0].token_expiry_ms, 1);
}

#[tokio::test]
async fn ended_returns_the_reason_of_the_kill() {
    let (state, _dir) = state();
    let identity = user(&state, "watched");
    let mut binding = bind(&state, &identity).expect("bind");
    state
        .session_registry
        .kill_session_by_id(binding.session_id(), KillReason::IdleTimeout);

    assert!(matches!(
        binding.ended().await,
        crate::Error::SessionIdleTimeout
    ));
}
