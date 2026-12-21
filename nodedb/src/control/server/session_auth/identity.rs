// SPDX-License-Identifier: BUSL-1.1

//! Identity resolution: TLS client certificate, API key, and trust mode.

use crate::control::security::audit::AuditEvent;
use crate::control::security::escalation::{
    AuthViolation, ViolationSubject, record_auth_violation,
};
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::security::session_identity::{api_key_record_identity, stored_user_identity};
use crate::control::state::SharedState;
use crate::types::TenantId;

/// Resolve an identity from a TLS client certificate CN.
///
/// Maps the certificate Common Name to a username in the credential store.
/// Used when `auth.mode = "certificate"` and client presents a TLS cert.
pub fn resolve_certificate_identity(
    state: &SharedState,
    cn: &str,
    peer_addr: &str,
) -> crate::Result<AuthenticatedIdentity> {
    // Map cert CN to username (direct mapping: CN = username).
    let identity = stored_user_identity(state, cn, AuthMethod::Certificate).ok_or_else(|| {
        record_auth_violation(
            state,
            AuthViolation {
                subject: ViolationSubject::Username(cn),
                tenant_id: None,
                source: peer_addr,
                detail: &format!("mTLS auth failed: no user for cert CN '{cn}'"),
            },
        );
        state.auth_metrics.record_auth_failure("certificate");
        crate::Error::RejectedAuthz {
            tenant_id: TenantId::new(0),
            resource: format!("no user mapped to certificate CN '{cn}'"),
        }
    })?;

    state.audit_record(
        AuditEvent::AuthSuccess,
        Some(identity.tenant_id),
        peer_addr,
        &format!("mTLS cert auth: {cn}"),
    );
    state.auth_metrics.record_auth_success("certificate");

    Ok(identity)
}

/// Verify an API key token and build an authenticated identity.
///
/// Shared by native protocol and HTTP API authentication paths.
/// Returns `None` if the token is invalid or the owner user is not found.
pub fn verify_api_key_identity(
    state: &SharedState,
    token: &str,
    peer_addr: &str,
    protocol: &str,
) -> Option<AuthenticatedIdentity> {
    let key_record = state.api_keys.verify_key(token)?;
    let identity = api_key_record_identity(state, &key_record)?;

    state.audit_record(
        AuditEvent::AuthSuccess,
        Some(identity.tenant_id),
        peer_addr,
        &format!(
            "{protocol} api_key auth: {} (key {})",
            identity.username, key_record.key_id
        ),
    );
    state.auth_metrics.record_auth_success("api_key");

    Some(identity)
}

/// Resolve an explicit trust-mode username to a durable stored identity.
pub fn trust_identity(state: &SharedState, username: &str) -> Option<AuthenticatedIdentity> {
    stored_user_identity(state, username, AuthMethod::Trust)
}

/// Resolve the configured durable principal for protocols that auto-authenticate
/// in trust mode without a client-supplied username.
pub fn configured_trust_identity(state: &SharedState) -> Option<AuthenticatedIdentity> {
    let username = state.credentials.configured_trust_superuser().ok()??;
    stored_user_identity(state, &username, AuthMethod::Trust)
}

#[cfg(test)]
#[path = "identity_tests.rs"]
mod tests;
