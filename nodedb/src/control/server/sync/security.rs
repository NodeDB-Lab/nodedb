// SPDX-License-Identifier: BUSL-1.1

//! Sync-layer security: bearer validation, token refresh hints, and silent
//! rejection logging.
//!
//! CRDT RLS is deliberately evaluated by Control admission against the exact
//! Data-Plane post-merge preview, not raw delta bytes.
//!
//! ## JWT on the handshake
//!
//! A `Handshake` frame and a `TokenRefresh` frame each carry a bearer token.
//! Both pass the gate every bearer route uses: the `[auth.jwt]` and catalog
//! providers, then the stateful JWT policy. The session keeps the identity and
//! its expiry. When the expiry enters the refresh window, the server sends a
//! `TokenRefreshRequired` hint, so the client can re-authenticate without
//! disconnection.
//!
//! ## Silent Rejection
//!
//! Rate-limited mutations may be dropped without a response while a full
//! forensic audit event records the session, principal, target, reason, and
//! payload hash. Authorization/RLS denials use typed `DeltaReject` responses.

use std::sync::Mutex;

use sha2::{Digest, Sha256};
use tracing::warn;

use super::wire::DeltaPushMsg;
use crate::control::security::audit::{
    AuditAuth, AuditEvent, AuditLog, AuditRecordInput, record_concurrent,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::server::session_auth::authenticate_bearer_jwt;
use crate::control::state::SharedState;

/// The reason a client receives for a refused bearer token. It is generic on
/// purpose, as on the HTTP bearer route: the client learns it is
/// unauthenticated, never why.
const INVALID_BEARER_TOKEN: &str = "invalid bearer token";

/// Result of validating a bearer token a sync client presents.
#[derive(Debug)]
pub enum UpgradeAuthResult {
    /// Authentication succeeded; session may proceed.
    Authenticated {
        identity: Box<AuthenticatedIdentity>,
        verified_jwt: Box<VerifiedJwtClaims>,
        /// Seconds until token expires (for refresh scheduling).
        expires_in_secs: u64,
    },
    /// Authentication failed. The session stays unauthenticated.
    Rejected { reason: &'static str },
}

/// Validate a bearer token from a `Handshake` or `TokenRefresh` frame.
///
/// With no `SharedState` nothing can verify the token, so it is rejected.
pub async fn validate_upgrade_token(
    shared: Option<&SharedState>,
    token: &str,
    peer_addr: &str,
    session_id: &str,
) -> UpgradeAuthResult {
    let verified = match shared {
        Some(state) => authenticate_bearer_jwt(state, token, peer_addr, session_id).await,
        None => None,
    };
    match verified {
        Some((identity, claims)) => UpgradeAuthResult::Authenticated {
            expires_in_secs: identity
                .token_expiry_ms
                .map_or(0, |expiry_ms| remaining_secs(expiry_ms, now_epoch_ms())),
            identity: Box::new(identity),
            verified_jwt: Box::new(claims),
        },
        None => UpgradeAuthResult::Rejected {
            reason: INVALID_BEARER_TOKEN,
        },
    }
}

/// Check if a session's token needs refresh (within refresh window of expiry).
///
/// Returns `Some(remaining_secs)` if the token should be refreshed. Returns
/// `None` if it is still healthy, or if the identity has no token expiry.
pub fn check_token_refresh_needed(
    token_expiry_ms: Option<u64>,
    refresh_window_secs: u64,
    now_ms: u64,
) -> Option<u64> {
    let remaining = remaining_secs(token_expiry_ms?, now_ms);
    (remaining <= refresh_window_secs).then_some(remaining)
}

/// Whole seconds from `now_ms` to `expiry_ms`, `0` once it passed.
fn remaining_secs(expiry_ms: u64, now_ms: u64) -> u64 {
    expiry_ms.saturating_sub(now_ms) / 1_000
}

/// Reason a sync delta was silently rejected.
#[derive(Debug, Clone)]
pub enum SyncRejectionReason {
    /// Rate limit exceeded.
    RateLimited { retry_after_ms: u64 },
    /// Token expired mid-session.
    TokenExpired,
}

impl std::fmt::Display for SyncRejectionReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RateLimited { retry_after_ms } => {
                write!(f, "rate limited (retry after {retry_after_ms}ms)")
            }
            Self::TokenExpired => write!(f, "token expired"),
        }
    }
}

/// Log a silent rejection to the audit log with full forensic detail.
///
/// No DeltaReject frame is sent to the client — this prevents information
/// leakage about which policies exist or what conditions triggered rejection.
pub fn log_silent_rejection(
    audit_log: &Mutex<AuditLog>,
    session_id: &str,
    identity: &AuthenticatedIdentity,
    delta: &DeltaPushMsg,
    reason: &SyncRejectionReason,
) {
    let delta_hash = sha256_hex(&delta.delta);

    let detail = format!(
        "sync silent reject: session={}, user={}, tenant={}, collection={}, doc={}, mutation_id={}, reason={}, delta_hash={}, delta_len={}",
        session_id,
        identity.username,
        identity.tenant_id.as_u64(),
        delta.collection,
        delta.document_id,
        delta.mutation_id,
        reason,
        delta_hash,
        delta.delta.len(),
    );

    record_concurrent(
        audit_log,
        AuditRecordInput {
            event: AuditEvent::AuthzDenied,
            tenant_id: Some(identity.tenant_id),
            database_id: None,
            source: session_id,
            detail: &detail,
            auth: &AuditAuth::default(),
        },
    );

    warn!(
        session = session_id,
        user = %identity.username,
        collection = %delta.collection,
        doc = %delta.document_id,
        mutation_id = delta.mutation_id,
        reason = %reason,
        "sync delta silently rejected"
    );
}

/// SHA-256 hex digest of arbitrary bytes (for forensic logging).
fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    format!("{:x}", hasher.finalize())
}

/// Current epoch milliseconds.
pub(super) fn now_epoch_ms() -> u64 {
    nodedb_types::wall_now_ns() / nodedb_types::NANOS_PER_MS as u64
}

#[cfg(test)]
#[path = "security_tests.rs"]
mod tests;
