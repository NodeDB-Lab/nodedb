// SPDX-License-Identifier: BUSL-1.1

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;

use pgwire::api::auth::{AuthSource, LoginInfo, Password};
use pgwire::error::{PgWireError, PgWireResult};

use crate::control::security::audit::AuditEvent;
use crate::control::security::credential::CredentialStore;
use crate::control::security::credential::store::ScramLookup;
use crate::control::security::escalation::{
    AuthViolation, ViolationSubject, record_auth_violation,
};
use crate::control::state::SharedState;

/// Bridges NodeDB's CredentialStore to pgwire's `AuthSource` trait.
pub struct NodeDbAuthSource {
    credentials: Arc<CredentialStore>,
    state: Arc<SharedState>,
}

impl NodeDbAuthSource {
    pub(super) fn new(credentials: Arc<CredentialStore>, state: Arc<SharedState>) -> Self {
        Self { credentials, state }
    }

    async fn lookup_password(&self, username: &str, source: &str) -> PgWireResult<Password> {
        // Record auth start time for constant-time floor enforcement on
        // credential and policy rejection paths.
        let auth_start = std::time::Instant::now();

        // Pre-authentication login rate-limit check — consulted before lockout
        // and before SCRAM credential lookup begins.
        use crate::control::security::ratelimit::limiter::LoginRateLimitOutcome;
        use crate::control::server::session_auth::enforce_auth_floor;
        let peer_ip_str = source
            .parse::<std::net::SocketAddr>()
            .map(|s| s.ip().to_string())
            .unwrap_or_else(|_| source.to_string());
        let rl_outcome = self.state.rate_limiter.check_login(&peer_ip_str, username);
        if !matches!(rl_outcome, LoginRateLimitOutcome::Allowed) {
            use crate::control::security::audit::{
                ArcAuditEmitter, AuditEmitContext, AuditEmitter,
            };
            let emitter = ArcAuditEmitter(std::sync::Arc::clone(&self.state.audit));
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
            emitter.emit(
                AuditEvent::LoginRateLimited,
                "login_rate_limit",
                &detail,
                AuditEmitContext::new(None, "", username),
            );
            self.state.auth_metrics.record_auth_failure("scram");
            // A rate-limit rejection is a TRANSIENT admission failure, not a
            // credential signal. It is surfaced as a distinct, retryable
            // TOO_MANY_CONNECTIONS (53300) error and logged distinctly
            // (LoginRateLimited above) — never collapsed into the invalid-
            // password error that wrong-password / lockout / unknown-user
            // return. The constant-time AUTH_FLOOR is deliberately skipped here:
            // this arm reveals nothing about account existence or password
            // correctness, so an early return leaks no timing oracle while the
            // genuine credential arms below keep their floor and stay mutually
            // indistinguishable.
            let msg = format!("too many login attempts; retry after {retry_after_secs}s");
            return Err(
                crate::control::server::pgwire::types::error_map::sqlstate_error(
                    nodedb_types::error::sqlstate::TOO_MANY_CONNECTIONS,
                    &msg,
                ),
            );
        }

        // Check lockout before returning credentials.
        if self.credentials.check_lockout(username).is_err() {
            // Audit only: a standing lockout refusing its own retries is the
            // verdict being enforced, not a fresh credential failure. The
            // failures that produced the lockout were counted where they
            // happened, in the SASL-failure arm of the startup handler.
            record_auth_violation(
                &self.state,
                AuthViolation {
                    subject: ViolationSubject::AuditOnly,
                    tenant_id: None,
                    source,
                    detail: &format!("user '{username}' is locked out"),
                },
            );
            // Constant-time floor for lockout rejection.
            enforce_auth_floor(auth_start).await;
            // The wire rejection must be indistinguishable from an ordinary
            // wrong-password failure: announcing "account locked" would
            // confirm the username and leak the lockout state to an
            // unauthenticated probe. The lockout is recorded in the audit
            // log above for operators.
            return Err(PgWireError::InvalidPassword(username.to_owned()));
        }

        match self.credentials.get_scram_credentials(username) {
            ScramLookup::Found(creds) => {
                // A non-empty warning means grace period or must_change_password.
                // pgwire's AuthSource doesn't surface NoticeResponse here; the
                // warning is stored in the factory and must be sent after auth
                // success via the on_startup hook. For now, log it — the
                // post-auth notice path requires plumbing that would touch
                // pgwire's internal state machine. The warning IS surfaced on
                // the native protocol path (see session_auth::authenticate).
                if let Some(ref w) = creds.warning {
                    tracing::warn!(username, warning = %w, "password warning at SCRAM credential fetch");
                }
                Ok(Password::new(Some(creds.salt), creds.salted_password))
            }
            ScramLookup::Rejected(_) => {
                // The lockout counter is driven from a single place — the
                // SASL-failure arm in `AuthStartup::Scram` — so that a
                // credential-lookup rejection here and a wrong-proof
                // failure there are not double-counted. That arm re-derives
                // the rejection reason and counts only genuine credential
                // failures. `get_password` only emits the audit record.
                record_auth_violation(
                    &self.state,
                    AuthViolation {
                        subject: ViolationSubject::AuditOnly,
                        tenant_id: None,
                        source,
                        detail: &format!("SCRAM credential lookup rejected for user: {username}"),
                    },
                );
                enforce_auth_floor(auth_start).await;
                Err(PgWireError::InvalidPassword(username.to_owned()))
            }
        }
    }
}

impl Debug for NodeDbAuthSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeDbAuthSource").finish()
    }
}

#[async_trait]
impl AuthSource for NodeDbAuthSource {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        self.lookup_password(login.user().unwrap_or("unknown"), login.host())
            .await
    }
}

#[cfg(test)]
mod tests {
    /// A password built at run time from the clock and the process id, with no
    /// literal in it, so no fixed value reaches a credential call.
    fn test_password(tag: u8) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::from(d.subsec_nanos()));
        let seed = nanos ^ (u64::from(std::process::id()) << 24) ^ u64::from(tag);
        (0..16u32)
            .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
            .collect()
    }

    use std::time::Instant;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::Role;
    use crate::control::server::session_auth::AUTH_FLOOR;
    use crate::types::{DatabaseId, TenantId};
    use crate::wal::WalManager;

    fn test_auth_source() -> (NodeDbAuthSource, Arc<CredentialStore>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("auth.wal")).expect("open wal"));
        let mut store =
            CredentialStore::open(&dir.path().join("system.redb")).expect("open credentials");
        store.set_lockout_policy(5, 300, 0);
        let credentials = Arc::new(store);
        let (dispatcher, _sides) = Dispatcher::new(1, 8);
        let state =
            SharedState::new_with_credentials(dispatcher, wal, Arc::clone(&credentials), false)
                .expect("shared state");
        state.rate_limiter.set_login_capacities(10_000, 10_000);
        let auth_source = NodeDbAuthSource::new(Arc::clone(&credentials), state);
        (auth_source, credentials, dir)
    }

    #[tokio::test]
    async fn get_password_enforces_auth_floor_for_rejected_scram_lookups() {
        let (auth_source, credentials, _dir) = test_auth_source();

        credentials
            .create_user(
                "inactive_user",
                &test_password(1),
                TenantId::new(1),
                vec![Role::ReadWrite],
            )
            .expect("create inactive_user");
        let mut inactive = credentials
            .stored_user("inactive_user")
            .expect("get inactive_user");
        inactive.is_active = false;
        credentials
            .catalog()
            .put_user(&inactive)
            .expect("persist inactive user");
        credentials.install_replicated_user(&inactive, None);

        credentials
            .create_user(
                "expired_user",
                &test_password(2),
                TenantId::new(1),
                vec![Role::ReadWrite],
            )
            .expect("create expired_user");
        credentials
            .set_password_expires_at("expired_user", 1)
            .expect("expire password");

        credentials
            .create_user(
                "must_change_user",
                &test_password(3),
                TenantId::new(1),
                vec![Role::ReadWrite],
            )
            .expect("create must_change_user");
        credentials
            .set_must_change_password("must_change_user", true)
            .expect("require password change");

        credentials
            .create_service_account(
                "svc_user",
                TenantId::new(1),
                vec![Role::ReadOnly],
                vec![DatabaseId::DEFAULT],
            )
            .expect("create service account");

        for account in [
            "unknown_user",
            "inactive_user",
            "expired_user",
            "must_change_user",
            "svc_user",
        ] {
            let started = Instant::now();
            let err = auth_source
                .lookup_password(account, "127.0.0.1:54321")
                .await
                .expect_err("rejected lookup must fail");
            let elapsed = started.elapsed();
            assert!(
                matches!(err, PgWireError::InvalidPassword(ref u) if u == account),
                "expected InvalidPassword for the looked-up account, got {err:?}"
            );
            assert!(
                elapsed >= AUTH_FLOOR,
                "a rejected SCRAM lookup took {elapsed:?} < {AUTH_FLOOR:?}"
            );
        }
    }
}
