// SPDX-License-Identifier: BUSL-1.1

//! Active session registry.
//!
//! Tracks every long-lived authenticated session with its kill signal and
//! credential version at bind time.  Provides:
//!
//! - Bounded capacity (`max_active_sessions`; 0 = unlimited).  Over-cap
//!   returns [`SessionCapExceeded`] — no LRU eviction of live sessions.
//! - Kill signals by user, tenant, API key, principal, IP and id (`kill.rs`).
//! - `list_all` for `SHOW SESSIONS`.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{RwLock, atomic::AtomicU64};

use tokio::sync::watch;

use nodedb_types::DatabaseId;

use crate::control::security::time::now_secs;

/// Reason a session was terminated.
///
/// Exhaustive matches required — no `_ =>` arms anywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillReason {
    /// Initial state — session is alive.
    Alive,
    /// Session killed because the associated user was dropped.
    UserDropped,
    /// Session closed because the per-database idle timeout elapsed.
    IdleTimeout,
    /// Session closed because the OIDC token expired.
    TokenExpired,
    /// Session closed because the OIDC token was revoked.
    TokenRevoked,
    /// Session killed by an administrator via `KILL SESSION` DDL.
    AdminKill,
}

impl KillReason {
    /// The error a session reports to its client. `None` for a live session.
    pub fn as_error(self) -> Option<crate::Error> {
        match self {
            Self::Alive => None,
            Self::UserDropped => Some(crate::Error::SessionUserDropped),
            Self::IdleTimeout => Some(crate::Error::SessionIdleTimeout),
            Self::TokenExpired => Some(crate::Error::SessionTokenExpired),
            Self::TokenRevoked => Some(crate::Error::SessionTokenRevoked),
            Self::AdminKill => Some(crate::Error::SessionKilledByAdmin),
        }
    }
}

/// The `SessionParams::auth_method` label of an OIDC bearer session.
pub const AUTH_METHOD_OIDC: &str = "oidc_bearer";

/// Whether a [`SessionCapExceeded`] rejection came from the global or per-user limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCapKind {
    Global,
    PerUser,
}

/// Error returned when `register` would exceed `max_active_sessions` or
/// `max_connections_per_user`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionCapExceeded {
    pub cap: usize,
    pub kind: SessionCapKind,
}

impl SessionCapExceeded {
    fn global(cap: usize) -> Self {
        Self {
            cap,
            kind: SessionCapKind::Global,
        }
    }

    fn per_user(cap: usize) -> Self {
        Self {
            cap,
            kind: SessionCapKind::PerUser,
        }
    }

    /// Returns `true` when the rejection was triggered by the per-user cap.
    pub fn is_per_user(&self) -> bool {
        self.kind == SessionCapKind::PerUser
    }
}

impl std::fmt::Display for SessionCapExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            SessionCapKind::Global => write!(
                f,
                "max_active_sessions ({}) exceeded — rejecting new login",
                self.cap
            ),
            SessionCapKind::PerUser => write!(
                f,
                "max_connections_per_user ({}) exceeded — rejecting new login",
                self.cap
            ),
        }
    }
}

impl std::error::Error for SessionCapExceeded {}

/// OIDC token claims retained on a live session for revocation-feed matching.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SessionTokenClaims {
    pub token_jti: Option<String>,
    pub token_sid: Option<String>,
    pub token_sub: String,
    pub token_iat: u64,
    pub token_provider: Option<String>,
}

impl SessionTokenClaims {
    pub fn from_verified(
        verified: &crate::control::security::jwks::registry::VerifiedJwtClaims,
    ) -> Self {
        let claims = verified.claims();
        Self {
            token_jti: claims.jti.clone(),
            token_sid: claims.sid.clone(),
            token_sub: claims.sub.clone(),
            token_iat: claims.iat,
            token_provider: verified.provider_name().map(str::to_owned),
        }
    }
}

/// Parameters for registering a new session.
pub struct SessionParams {
    pub user_id: u64,
    pub username: String,
    pub db_user: String,
    pub peer_addr: String,
    pub protocol: String,
    pub auth_method: String,
    pub tenant_id: u64,
    /// Per-user credential version at the time of authentication.
    pub credential_version: u64,
    /// The database this session is bound to at login time (0 = unbound).
    pub current_database: Option<DatabaseId>,
    /// OIDC token expiry in milliseconds since epoch (0 = no token-bound expiry).
    pub token_expiry_ms: Option<u64>,
    /// The API key that authenticated the session.
    pub api_key_id: Option<String>,
    /// OIDC token claims for revocation matching.
    pub token_claims: Option<SessionTokenClaims>,
}

/// A registered session.
pub(super) struct RegisteredSession {
    pub(super) user_id: u64,
    pub(super) db_user: String,
    pub(super) peer_addr: String,
    protocol: String,
    pub(super) auth_method: String,
    pub(super) tenant_id: u64,
    /// The API key that authenticated the session.
    pub(super) api_key_id: Option<String>,
    /// OIDC token claims for live-session revocation matching.
    pub(super) token_claims: parking_lot::RwLock<Option<SessionTokenClaims>>,
    connected_at: u64,
    last_active: AtomicU64,
    /// Kill signal carrying the reason for termination.
    pub(super) kill_tx: watch::Sender<KillReason>,
    /// Credential version at bind time; used for `SHOW SESSIONS`.
    credential_version: u64,
    /// The database this session is currently bound to (0 = unbound).
    current_database: AtomicU64,
    /// Idle timeout in seconds for this session's database (0 = no timeout).
    idle_timeout_secs: AtomicU64,
    /// OIDC token expiry in milliseconds since epoch (0 = no token-bound expiry).
    token_expiry_ms: AtomicU64,
    /// Bytes received (decoded payload size).
    bytes_in: AtomicU64,
    /// Bytes sent (response payload size).
    bytes_out: AtomicU64,
    /// Short digest of the currently executing statement, if any.
    current_statement_digest: RwLock<Option<String>>,
}

impl RegisteredSession {
    pub(super) fn current_database(&self) -> DatabaseId {
        DatabaseId::new(self.current_database.load(Ordering::Relaxed))
    }
}

/// Thread-safe registry of active authenticated sessions.
pub struct SessionRegistry {
    /// session_id → registered session.
    pub(super) sessions: RwLock<HashMap<String, RegisteredSession>>,
    /// Global cap (`max_active_sessions`); 0 = unlimited.
    max_sessions: usize,
    /// Per-user cap (`max_connections_per_user`); 0 = unlimited.
    max_connections_per_user: usize,
}

impl SessionRegistry {
    /// Create an unbounded registry.
    pub fn new() -> Self {
        Self::with_caps(0, 0)
    }

    /// Create a registry with a global session cap. 0 = unlimited.
    pub fn with_cap(max_sessions: usize) -> Self {
        Self::with_caps(max_sessions, 0)
    }

    /// Create a registry with both global (`max_sessions`) and per-user
    /// (`max_connections_per_user`) caps. 0 = unlimited for each bound.
    pub fn with_caps(max_sessions: usize, max_connections_per_user: usize) -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            max_sessions,
            max_connections_per_user,
        }
    }

    /// Register a new session.
    ///
    /// Returns a kill-signal receiver the session loop must check at each
    /// request boundary.  Returns [`SessionCapExceeded`] when the global
    /// or per-user cap is reached.
    pub fn register(
        &self,
        session_id: &str,
        params: &SessionParams,
    ) -> Result<watch::Receiver<KillReason>, SessionCapExceeded> {
        let now = now_secs();
        let (kill_tx, kill_rx) = watch::channel(KillReason::Alive);
        let current_database_u64 = params.current_database.map(|d| d.as_u64()).unwrap_or(0);
        let token_expiry = params.token_expiry_ms.unwrap_or(0);
        let entry = RegisteredSession {
            user_id: params.user_id,
            db_user: params.db_user.clone(),
            peer_addr: params.peer_addr.clone(),
            protocol: params.protocol.clone(),
            auth_method: params.auth_method.clone(),
            tenant_id: params.tenant_id,
            api_key_id: params.api_key_id.clone(),
            token_claims: parking_lot::RwLock::new(params.token_claims.clone()),
            connected_at: now,
            last_active: AtomicU64::new(now),
            kill_tx,
            credential_version: params.credential_version,
            current_database: AtomicU64::new(current_database_u64),
            idle_timeout_secs: AtomicU64::new(0),
            token_expiry_ms: AtomicU64::new(token_expiry),
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            current_statement_digest: RwLock::new(None),
        };

        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        let replacing = sessions.contains_key(session_id);
        let active_total = sessions.len().saturating_sub(usize::from(replacing));
        if self.max_sessions > 0 && active_total >= self.max_sessions {
            return Err(SessionCapExceeded::global(self.max_sessions));
        }
        if self.max_connections_per_user > 0 {
            let active_for_user = sessions
                .iter()
                .filter(|(id, existing)| {
                    id.as_str() != session_id && same_user_principal(existing, params)
                })
                .count();
            if active_for_user >= self.max_connections_per_user {
                return Err(SessionCapExceeded::per_user(self.max_connections_per_user));
            }
        }
        sessions.insert(session_id.to_string(), entry);
        Ok(kill_rx)
    }

    /// Unregister a session on disconnect.
    pub fn unregister(&self, session_id: &str) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions.remove(session_id);
    }

    /// Look up a session's bound database without signalling kill_tx.
    /// Used by the KILL SESSION DDL to resolve `current_database` for the
    /// authority check before deciding whether to kill.
    pub fn lookup_session_database(&self, session_id: &str) -> Option<DatabaseId> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .get(session_id)
            .map(|s| DatabaseId::new(s.current_database.load(Ordering::Relaxed)))
    }

    /// Count active sessions, optionally filtered by numeric user ID.
    pub fn count(&self, user_filter: Option<u64>) -> usize {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        match user_filter {
            Some(uid) => sessions.values().filter(|s| s.user_id == uid).count(),
            None => sessions.len(),
        }
    }

    /// Update last-active timestamp (called at each request boundary).
    pub fn touch(&self, session_id: &str) {
        let now = now_secs();
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id) {
            s.last_active.store(now, Ordering::Relaxed);
        }
    }

    /// Update last-active timestamp and increment byte counters.
    pub fn touch_with_bytes(&self, session_id: &str, bytes_in_delta: u64, bytes_out_delta: u64) {
        let now = now_secs();
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id) {
            s.last_active.store(now, Ordering::Relaxed);
            s.bytes_in.fetch_add(bytes_in_delta, Ordering::Relaxed);
            s.bytes_out.fetch_add(bytes_out_delta, Ordering::Relaxed);
        }
    }

    /// Set the current statement digest for a session.
    pub fn set_current_statement(&self, session_id: &str, digest: String) {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id)
            && let Ok(mut g) = s.current_statement_digest.write()
        {
            *g = Some(digest);
        }
    }

    /// Clear the current statement digest (called after response is sent).
    pub fn clear_current_statement(&self, session_id: &str) {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id)
            && let Ok(mut g) = s.current_statement_digest.write()
        {
            *g = None;
        }
    }

    /// Update the current database binding for a session.
    pub fn set_current_database(&self, session_id: &str, db_id: DatabaseId) {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id) {
            s.current_database.store(db_id.as_u64(), Ordering::Relaxed);
        }
    }

    /// Update the OIDC token expiry for a session.
    pub fn set_token_expiry(&self, session_id: &str, exp_ms: u64) {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id) {
            s.token_expiry_ms.store(exp_ms, Ordering::Relaxed);
        }
    }

    /// Atomically replace the OIDC token claims tracked for a session (e.g. on token refresh).
    pub fn set_token_claims(&self, session_id: &str, claims: SessionTokenClaims) {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id) {
            *s.token_claims.write() = Some(claims);
        }
    }

    /// Update the idle timeout (seconds) cached for a session.
    pub fn set_idle_timeout_secs(&self, session_id: &str, secs: u64) {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        if let Some(s) = sessions.get(session_id) {
            s.idle_timeout_secs.store(secs, Ordering::Relaxed);
        }
    }

    /// Iterate over all sessions for the idle sweeper.
    ///
    /// Returns a snapshot of session info sufficient for sweep decisions.
    pub fn sweep_snapshot(&self) -> Vec<SweepEntry> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .iter()
            .map(|(id, s)| SweepEntry {
                session_id: id.clone(),
                last_active_secs: s.last_active.load(Ordering::Relaxed),
                idle_timeout_secs: s.idle_timeout_secs.load(Ordering::Relaxed),
                token_expiry_ms: s.token_expiry_ms.load(Ordering::Relaxed),
                current_database: DatabaseId::new(s.current_database.load(Ordering::Relaxed)),
                tenant_id: s.tenant_id,
                db_user: s.db_user.clone(),
                busy: s
                    .current_statement_digest
                    .read()
                    .map_or(true, |digest| digest.is_some()),
            })
            .collect()
    }

    /// List all active sessions for `SHOW SESSIONS`.
    pub fn list_all(&self) -> Vec<SessionInfo> {
        let now_s = now_secs();
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .iter()
            .map(|(id, s)| {
                let last_active = s.last_active.load(Ordering::Relaxed);
                let token_expiry_ms = s.token_expiry_ms.load(Ordering::Relaxed);
                let token_expires_in_seconds = if token_expiry_ms == 0 {
                    None
                } else {
                    let exp_secs = token_expiry_ms / 1000;
                    Some(exp_secs.saturating_sub(now_s))
                };
                let digest = s
                    .current_statement_digest
                    .read()
                    .ok()
                    .and_then(|g| g.clone());
                SessionInfo {
                    session_id: id.clone(),
                    user_id: s.user_id,
                    db_user: s.db_user.clone(),
                    auth_method: s.auth_method.clone(),
                    connected_at: s.connected_at,
                    last_active,
                    client_ip: s.peer_addr.clone(),
                    protocol: s.protocol.clone(),
                    tenant_id: s.tenant_id,
                    credential_version: s.credential_version,
                    current_database: DatabaseId::new(s.current_database.load(Ordering::Relaxed)),
                    idle_seconds: now_s.saturating_sub(last_active),
                    bytes_in: s.bytes_in.load(Ordering::Relaxed),
                    bytes_out: s.bytes_out.load(Ordering::Relaxed),
                    current_statement_digest: digest,
                    token_expires_in_seconds,
                }
            })
            .collect()
    }

    /// Returns the maximum session cap (0 = unlimited).
    pub fn cap(&self) -> usize {
        self.max_sessions
    }

    /// Returns the per-user active connection cap (0 = unlimited).
    pub fn per_user_cap(&self) -> usize {
        self.max_connections_per_user
    }
}

/// Stored users share numeric `user_id` across all local auth methods; OIDC
/// sessions occupy a separate identity space keyed by OIDC id or subject.
fn same_user_principal(existing: &RegisteredSession, incoming: &SessionParams) -> bool {
    let existing_is_oidc = existing.auth_method == AUTH_METHOD_OIDC;
    let incoming_is_oidc = incoming.auth_method == AUTH_METHOD_OIDC;
    if existing_is_oidc != incoming_is_oidc {
        return false;
    }
    if existing.user_id != 0 || incoming.user_id != 0 {
        existing.user_id == incoming.user_id
    } else {
        existing.db_user == incoming.db_user
    }
}

/// Lightweight snapshot entry produced for the idle sweeper.
#[derive(Debug, Clone)]
pub struct SweepEntry {
    pub session_id: String,
    pub last_active_secs: u64,
    pub idle_timeout_secs: u64,
    pub token_expiry_ms: u64,
    pub current_database: DatabaseId,
    pub tenant_id: u64,
    pub db_user: String,
    /// The session runs a statement or serves a stream, so it is not idle.
    pub busy: bool,
}

impl From<SessionCapExceeded> for crate::Error {
    fn from(e: SessionCapExceeded) -> Self {
        match e.kind {
            SessionCapKind::Global => crate::Error::SessionCapExceeded { cap: e.cap },
            SessionCapKind::PerUser => crate::Error::UserConnectionCapExceeded { cap: e.cap },
        }
    }
}

impl Default for SessionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Session info for `SHOW SESSIONS` output.
#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub session_id: String,
    pub user_id: u64,
    pub db_user: String,
    pub auth_method: String,
    pub connected_at: u64,
    pub last_active: u64,
    pub client_ip: String,
    pub protocol: String,
    pub tenant_id: u64,
    pub credential_version: u64,
    /// The database this session is currently bound to.
    pub current_database: DatabaseId,
    /// Seconds since last activity.
    pub idle_seconds: u64,
    /// Bytes received from the client (decoded payload size).
    pub bytes_in: u64,
    /// Bytes sent to the client (response payload size).
    pub bytes_out: u64,
    /// Short digest of the currently executing statement, if any.
    pub current_statement_digest: Option<String>,
    /// Seconds until the OIDC token expires (None if not OIDC).
    pub token_expires_in_seconds: Option<u64>,
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
