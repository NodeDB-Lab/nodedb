use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_types::TenantId;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::audit::AuditEvent;
use crate::control::security::credential::store::CredentialStore;
use crate::control::security::identity::Role;
use crate::control::server::session_auth::AUTH_FLOOR;
use crate::wal::WalManager;

use super::*;

fn fresh_test_secret() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn auth_state(
    max_failed: u32,
    ip_cap: u64,
    user_cap: u64,
) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create temp dir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let mut store =
        CredentialStore::open(&dir.path().join("system.redb")).expect("open credential store");
    store.set_lockout_policy(max_failed, 300, 0);
    let credentials = Arc::new(store);
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new_with_credentials(dispatcher, wal, credentials, false)
        .expect("create shared state");
    state.rate_limiter.set_login_capacities(ip_cap, user_cap);
    (state, dir)
}

fn auth_cmd(args: &[&[u8]]) -> RespCommand {
    RespCommand {
        name: "AUTH".to_string(),
        args: args.iter().map(|a| a.to_vec()).collect(),
    }
}

fn session_from(peer: &str) -> RespSession {
    RespSession {
        peer_addr: peer.to_string(),
        ..RespSession::default()
    }
}

#[tokio::test]
async fn lockout_refuses_correct_password_and_enforces_auth_floor() {
    let (state, _dir) = auth_state(2, 100, 100);
    let valid_secret = fresh_test_secret();
    let wrong_secret = fresh_test_secret();
    state
        .credentials
        .create_user(
            "alice",
            &valid_secret,
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create alice");

    let mut session = session_from("127.0.0.1:41001");
    for _ in 0..2 {
        let start = Instant::now();
        let reply = handle_auth(
            &auth_cmd(&[b"alice", wrong_secret.as_bytes()]),
            &mut session,
            &state,
        )
        .await;
        let elapsed = start.elapsed();
        assert_eq!(reply, RespValue::err(WRONGPASS_ERROR));
        assert!(elapsed >= AUTH_FLOOR, "wrong password elapsed {elapsed:?}");
    }

    // Locked account refuses even the valid secret and keeps the floor.
    let start = Instant::now();
    let locked_reply = handle_auth(
        &auth_cmd(&[b"alice", valid_secret.as_bytes()]),
        &mut session,
        &state,
    )
    .await;
    let elapsed = start.elapsed();
    assert_eq!(locked_reply, RespValue::err(WRONGPASS_ERROR));
    assert!(elapsed >= AUTH_FLOOR, "lockout elapsed {elapsed:?}");
    assert!(session.identity.is_none());
}

#[tokio::test]
async fn closed_login_admission_window_returns_retryable_error_and_audits() {
    let (state, _dir) = auth_state(10, 2, 100);
    let valid_secret = fresh_test_secret();
    let wrong_secret = fresh_test_secret();
    state
        .credentials
        .create_user(
            "bob",
            &valid_secret,
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create bob");

    let mut s1 = session_from("10.0.0.55:50001");
    for _ in 0..2 {
        let reply = handle_auth(
            &auth_cmd(&[b"bob", wrong_secret.as_bytes()]),
            &mut s1,
            &state,
        )
        .await;
        assert_eq!(reply, RespValue::err(WRONGPASS_ERROR));
    }

    // Per-IP window is now closed; even another user with valid secret is
    // refused before credential verification with retryable guidance.
    state
        .credentials
        .create_user(
            "carol",
            &valid_secret,
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create carol");
    let mut s2 = session_from("10.0.0.55:50002");
    let start = Instant::now();
    let limited = handle_auth(
        &auth_cmd(&[b"carol", valid_secret.as_bytes()]),
        &mut s2,
        &state,
    )
    .await;
    let elapsed = start.elapsed();
    assert!(
        matches!(&limited, RespValue::Error(msg) if msg.contains("too many login attempts, retry shortly")),
        "expected retryable rate-limit refusal, got {limited:?}"
    );
    assert!(
        elapsed < Duration::from_millis(150),
        "rate-limit exit skips Argon2/AUTH_FLOOR, took {elapsed:?}"
    );
    assert!(s2.identity.is_none());

    let log = state.audit.lock().expect("audit lock");
    assert!(!log.query_by_event(&AuditEvent::LoginRateLimited).is_empty());
    assert!(!log.query_by_event(&AuditEvent::AuthFailure).is_empty());
}

#[tokio::test]
async fn malformed_args_and_policy_denial_do_not_record_lockout_strike() {
    let (state, _dir) = auth_state(2, 100, 100);
    let valid_secret = fresh_test_secret();
    state
        .credentials
        .create_user(
            "dana",
            &valid_secret,
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create dana");
    state
        .credentials
        .set_must_change_password("dana", true)
        .expect("set must_change");

    let mut session = session_from("127.0.0.1:41002");
    for _ in 0..3 {
        let malformed = handle_auth(&auth_cmd(&[b"dana", &[0xff]]), &mut session, &state).await;
        assert!(matches!(malformed, RespValue::Error(_)));
        let policy = handle_auth(
            &auth_cmd(&[b"dana", valid_secret.as_bytes()]),
            &mut session,
            &state,
        )
        .await;
        assert_eq!(policy, RespValue::err(WRONGPASS_ERROR));
    }

    assert!(
        state.credentials.check_lockout("dana").is_ok(),
        "malformed args and policy denials must never lock the account"
    );
}
