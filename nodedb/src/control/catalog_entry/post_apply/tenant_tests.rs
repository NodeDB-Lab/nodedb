use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::sessions::SessionParams;
use crate::wal::WalManager;

fn session_in_tenant(user_id: u64, tenant_id: u64) -> SessionParams {
    SessionParams {
        user_id,
        username: format!("user{user_id}"),
        db_user: format!("user{user_id}"),
        peer_addr: "127.0.0.1:5555".to_string(),
        protocol: "native".to_string(),
        auth_method: "password".to_string(),
        tenant_id,
        credential_version: 0,
        current_database: None,
        token_expiry_ms: None,
        api_key_id: None,
        token_claims: None,
    }
}

/// This post-apply runs on every node, so the kill reaches every node's
/// sessions. A user whose id equals the tenant's number keeps its session.
#[test]
fn the_cutover_ends_the_moved_tenants_sessions_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("t.wal")).expect("wal"));
    let (dispatcher, _) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let moved = state
        .session_registry
        .register("moved", &session_in_tenant(5, 7))
        .expect("register");
    let other = state
        .session_registry
        .register("other", &session_in_tenant(7, 8))
        .expect("register");

    move_cutover_sync(7, 70, 71, &[], Arc::clone(&state));

    assert_eq!(*moved.borrow(), KillReason::AdminKill);
    assert_eq!(*other.borrow(), KillReason::Alive);
}
