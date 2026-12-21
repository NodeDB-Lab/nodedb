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
#[path = "handler_auth_tests.rs"]
mod tests;
