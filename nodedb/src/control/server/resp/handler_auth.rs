// SPDX-License-Identifier: BUSL-1.1

//! RESP `AUTH` command handler with pre-authentication admission rate
//! limiting, account lockout enforcement, and a shared constant-time floor.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;

use nodedb_types::DatabaseId;

use crate::control::security::audit::{
    ArcAuditEmitter, AuditEmitContext, AuditEmitter, AuditEvent,
};
use crate::control::security::credential::store::{AuthRejection, PasswordVerification};
use crate::control::security::escalation::{
    AuthViolation, ViolationSubject, record_auth_violation,
};
use crate::control::security::identity::AuthMethod;
use crate::control::security::ratelimit::limiter::LoginRateLimitOutcome;
use crate::control::security::sessions::{SessionBindRequest, bind_session};
use crate::control::server::session_auth::{check_transport_security, enforce_auth_floor};
use crate::control::state::SharedState;

use super::codec::RespValue;
use super::command::RespCommand;
use super::session::RespSession;

const WRONGPASS_ERROR: &str = "WRONGPASS invalid username-password pair";

/// `AUTH [username] password`
///
/// Redis supports two forms:
/// - `AUTH password` — authenticates with default username `"nodedb"`
/// - `AUTH username password` — authenticates with explicit username
///
/// On success, updates `session.tenant_id`, `session.identity`, and
/// `session.binding`. On failure, leaves any existing session intact.
pub(super) async fn handle_auth(
    cmd: &RespCommand,
    session: &mut RespSession,
    state: &SharedState,
) -> RespValue {
    // Missing or non-UTF-8 arguments are malformed commands, not empty
    // credentials that could charge rate-limit or lockout counters.
    let (username, password) = match cmd.argc() {
        1 => match cmd.arg_str(0) {
            Some(password) => ("nodedb", password),
            None => return RespValue::err("ERR invalid password for 'auth' command"),
        },
        2 => match (cmd.arg_str(0), cmd.arg_str(1)) {
            (Some(username), Some(password)) => (username, password),
            _ => return RespValue::err("ERR invalid arguments for 'auth' command"),
        },
        _ => return RespValue::err("ERR wrong number of arguments for 'auth' command"),
    };

    let auth_start = Instant::now();
    let peer_ip_str = peer_ip_string(&session.peer_addr);

    // Consult the pre-authentication per-IP / per-user admission window before
    // lockout or Argon2 verification so closed windows shed load cheaply.
    let rl_outcome = state.rate_limiter.check_login(&peer_ip_str, username);
    if !matches!(rl_outcome, LoginRateLimitOutcome::Allowed) {
        let (detail, retry_after_secs) = match rl_outcome {
            LoginRateLimitOutcome::IpExceeded { retry_after_secs } => (
                format!("login rate limited (ip={peer_ip_str}): {username}"),
                retry_after_secs,
            ),
            LoginRateLimitOutcome::UserExceeded { retry_after_secs } => (
                format!("login rate limited (user): {username}"),
                retry_after_secs,
            ),
            LoginRateLimitOutcome::Allowed => unreachable!(),
        };
        let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
        emitter.emit(
            AuditEvent::LoginRateLimited,
            "login_rate_limit",
            &detail,
            AuditEmitContext::new(None, "", username),
        );
        record_auth_violation(
            state,
            AuthViolation {
                subject: ViolationSubject::AuditOnly,
                tenant_id: None,
                source: &session.peer_addr,
                detail: &detail,
            },
        );
        state.auth_metrics.record_auth_failure("resp_password");
        return RespValue::from_error(&crate::Error::RateExceeded {
            gate: "login".into(),
            detail: "too many login attempts, retry shortly".into(),
            retry_after_ms: retry_after_secs.saturating_mul(1000),
        });
    }

    // Enforce account lockout and apply the shared timing floor so locked
    // accounts cannot be distinguished from wrong passwords by error or timing.
    if state.credentials.check_lockout(username).is_err() {
        record_auth_violation(
            state,
            AuthViolation {
                subject: ViolationSubject::AuditOnly,
                tenant_id: None,
                source: &session.peer_addr,
                detail: &format!("user '{username}' is locked out"),
            },
        );
        state.auth_metrics.record_auth_failure("resp_password");
        enforce_auth_floor(auth_start).await;
        return RespValue::err(WRONGPASS_ERROR);
    }

    match state
        .credentials
        .verify_password_with_status(username, password)
    {
        PasswordVerification::Verified(_) => {}
        PasswordVerification::Rejected(reason) => {
            // Only genuine credential failures count toward lockout and the
            // login brute-force window; policy rejections and malformed inputs
            // must not.
            let subject = if reason == AuthRejection::BadCredential {
                let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
                let peer_ip = parse_peer_ip(&session.peer_addr);
                state
                    .credentials
                    .record_login_failure(username, peer_ip, &emitter);
                state
                    .rate_limiter
                    .record_login_failure(&peer_ip_str, username);
                ViolationSubject::Username(username)
            } else {
                ViolationSubject::AuditOnly
            };
            record_auth_violation(
                state,
                AuthViolation {
                    subject,
                    tenant_id: None,
                    source: &session.peer_addr,
                    detail: &format!("resp password auth failed: {username}"),
                },
            );
            state.auth_metrics.record_auth_failure("resp_password");
            enforce_auth_floor(auth_start).await;
            return RespValue::err(WRONGPASS_ERROR);
        }
    }

    state.credentials.record_login_success(username);

    match state
        .credentials
        .to_identity(username, AuthMethod::CleartextPassword)
    {
        Some(identity) => {
            // Enforce transport policy before mutating the session so a
            // rejected connection stays unauthenticated.
            if let Err(e) =
                check_transport_security(state, &identity, session.transport, &session.peer_addr)
            {
                return RespValue::err(format!("NOPERM {e}"));
            }
            let binding = match bind_session(
                state,
                SessionBindRequest::new(&identity, "resp", &session.peer_addr)
                    .in_database(DatabaseId::DEFAULT),
            ) {
                Ok(binding) => binding,
                Err(e) => return RespValue::from_error(&e),
            };
            session.binding = Some(binding);
            session.tenant_id = identity.tenant_id;
            session.identity = Some(identity);
            state.auth_metrics.record_auth_success("resp_password");
            RespValue::ok()
        }
        None => RespValue::err("ERR user not found after authentication"),
    }
}

fn peer_ip_string(peer_addr: &str) -> String {
    peer_addr
        .parse::<SocketAddr>()
        .map(|s| s.ip().to_string())
        .unwrap_or_else(|_| peer_addr.to_string())
}

fn parse_peer_ip(peer_addr: &str) -> Option<IpAddr> {
    peer_addr
        .parse::<SocketAddr>()
        .ok()
        .map(|s| s.ip())
        .or_else(|| peer_addr.parse::<IpAddr>().ok())
}

#[cfg(test)]
mod tests {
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
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        format!("{:x}-{:x}-{:x}", std::process::id(), n, nanos)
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
}
