// SPDX-License-Identifier: BUSL-1.1

//! Post-identity authorization guards: blacklist, transport security, risk,
//! and rate-limit checks.

use crate::control::security::auth_context::AuthContext;
use crate::control::security::blacklist::store::user_entry_id;
use crate::control::security::escalation::{
    AuthViolation, ViolationSubject, record_auth_violation,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jit::auth_user::namespaced_auth_user_key;
use crate::control::security::tls_policy::TransportSecurity;
use crate::control::state::SharedState;

pub(super) fn scoped_auth_user_key(identity: &AuthenticatedIdentity) -> (String, String) {
    let user_id = user_entry_id(identity.user_id, &identity.username);
    let scoped_key = namespaced_auth_user_key(
        identity.tenant_id.as_u64(),
        identity.auth_user_provider(),
        &user_id,
    );
    (user_id, scoped_key)
}

/// Check if a user is blacklisted. Returns `Err` if blocked.
///
/// Called after identity is resolved, before authorization.
pub fn check_blacklist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
) -> crate::Result<()> {
    // Check user blacklist (raw subject/user_id or canonical namespaced key).
    let (user_id, scoped_key) = scoped_auth_user_key(identity);
    if let Some(entry) = state
        .blacklist
        .check_user(&user_id)
        .or_else(|| state.blacklist.check_user(&scoped_key))
    {
        record_auth_violation(
            state,
            AuthViolation {
                subject: ViolationSubject::Identity(identity),
                tenant_id: Some(identity.tenant_id),
                source: peer_addr,
                detail: &format!(
                    "blacklisted user '{}' denied: {}",
                    identity.username, entry.reason
                ),
            },
        );
        return Err(crate::Error::RejectedAuthz {
            tenant_id: identity.tenant_id,
            resource: format!("user blacklisted: {}", entry.reason),
        });
    }

    // Check IP blacklist.
    if let Some(entry) = state.blacklist.check_ip(peer_addr) {
        record_auth_violation(
            state,
            AuthViolation {
                subject: ViolationSubject::Identity(identity),
                tenant_id: Some(identity.tenant_id),
                source: peer_addr,
                detail: &format!("blacklisted IP '{peer_addr}' denied: {}", entry.reason),
            },
        );
        return Err(crate::Error::RejectedAuthz {
            tenant_id: identity.tenant_id,
            resource: format!("IP blacklisted: {}", entry.reason),
        });
    }

    // Check auth user status (namespaced by tenant and provider/local).
    if let Some(ctx_status) = state.auth_users.get_status(&scoped_key)
        && ctx_status.is_blocked()
    {
        // Audit only: this rejection *is* the standing verdict being
        // enforced, so counting it would let a retry loop advance the
        // ladder from its own refusals.
        record_auth_violation(
            state,
            AuthViolation {
                subject: ViolationSubject::AuditOnly,
                tenant_id: Some(identity.tenant_id),
                source: peer_addr,
                detail: &format!(
                    "auth user '{}' denied: account {}",
                    identity.username, ctx_status
                ),
            },
        );
        return Err(crate::Error::RejectedAuthz {
            tenant_id: identity.tenant_id,
            resource: format!("account {ctx_status}"),
        });
    }

    // Check org status overrides member status.
    // If any of the user's orgs is suspended/banned, block the user.
    let user_org_ids = state.orgs.orgs_for_user(&user_id);
    for org_id in &user_org_ids {
        if !state.orgs.is_active(org_id) {
            // Audit only: the org's status, not the user's conduct, is what
            // refuses this request.
            record_auth_violation(
                state,
                AuthViolation {
                    subject: ViolationSubject::AuditOnly,
                    tenant_id: Some(identity.tenant_id),
                    source: peer_addr,
                    detail: &format!(
                        "org '{}' is not active — user '{}' blocked",
                        org_id, identity.username
                    ),
                },
            );
            return Err(crate::Error::RejectedAuthz {
                tenant_id: identity.tenant_id,
                resource: format!("organization '{org_id}' is suspended"),
            });
        }
    }

    Ok(())
}

/// Enforce the TLS policy for the connection an authenticated identity
/// arrived on.
///
/// `transport` is what the connection negotiated, captured at accept by the
/// listener that owns the socket and carried to here — the earliest point at
/// which `is_superuser` is known, which the policy's cleartext carve-out needs.
/// Every transport that can carry a client connection calls this once its
/// identity is resolved.
///
/// Refusals use [`crate::Error::RejectedAuthz`], the same authorization
/// rejection the blacklist, account-status, and risk guards raise, so clients
/// see one consistent non-retryable code; the reason string names the
/// transport fault. Returns `Ok(())` when enforcement is off — the default.
pub fn check_transport_security(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    transport: TransportSecurity,
    peer_addr: &str,
) -> crate::Result<()> {
    let Err(refusal) = state
        .tls_policy
        .check_connection(transport, identity.is_superuser)
    else {
        return Ok(());
    };

    // A transport refusal is a repeated-violation signal like any other
    // rejection on this path, so it goes through the shared recorder: one
    // call, audit entry plus violation count.
    record_auth_violation(
        state,
        AuthViolation {
            subject: ViolationSubject::Identity(identity),
            tenant_id: Some(identity.tenant_id),
            source: peer_addr,
            detail: &format!("TLS policy refused user '{}': {refusal}", identity.username),
        },
    );

    Err(crate::Error::RejectedAuthz {
        tenant_id: identity.tenant_id,
        resource: refusal.to_string(),
    })
}

/// Enforce the adaptive-auth risk decision for a request.
///
/// The score itself was computed once, in
/// [`RequestAuthScopeBuilder::build`](crate::control::security::request_scope::RequestAuthScopeBuilder::build),
/// where the transport's real client address was in hand; this guard only
/// turns the stamped `$auth.risk_score` into a refusal. Returns `Ok(())`
/// when scoring is disabled or the score is in the allow band.
///
/// Refusals use [`crate::Error::RejectedAuthz`] — the same authorization
/// rejection the blacklist and account-status guards raise on this path, so
/// clients see one consistent, non-retryable code for "this request is not
/// allowed" rather than a risk-specific status they would have to learn.
/// The reason string distinguishes the three cases (deny, step-up required,
/// unassessed).
pub fn check_risk(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    auth_ctx: &AuthContext,
    peer_addr: &str,
) -> crate::Result<()> {
    let Some(refusal) = state.risk_scorer.refusal_for(auth_ctx) else {
        return Ok(());
    };

    // A refusal here is exactly the repeated-violation signal auto-escalation
    // consumes, so it goes through the shared recorder like every other
    // rejection: one call, audit entry plus violation count.
    record_auth_violation(
        state,
        AuthViolation {
            subject: ViolationSubject::Identity(identity),
            tenant_id: Some(identity.tenant_id),
            source: peer_addr,
            detail: &format!(
                "risk gate refused user '{}': {}",
                identity.username, refusal.audit_detail
            ),
        },
    );

    Err(crate::Error::RejectedAuthz {
        tenant_id: identity.tenant_id,
        resource: refusal.resource,
    })
}

/// Check rate limit for a request.
///
/// Called after identity and blacklist checks, before query execution.
/// Returns `Err(RateLimited)` if the request exceeds the rate limit.
///
/// Tenant and database QPS caps are read from the quota catalog when available.
/// Check order: user → org → tenant → database.
pub fn check_rate_limit(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    auth_ctx: &AuthContext,
    operation: &str,
    database_id: nodedb_types::DatabaseId,
) -> crate::Result<crate::control::security::ratelimit::limiter::RateLimitResult> {
    use crate::control::security::ratelimit::limiter::QuotaCheckParams;

    let plan_tier = auth_ctx.metadata.get("plan").and_then(|v| v.as_str());

    // Resolve tenant and database QPS caps from the quota catalog if available.
    let quota_params = {
        let catalog = state.credentials.catalog();
        let tenant_max_qps = catalog
            .get_tenant_quota(database_id, identity.tenant_id)
            .ok()
            .flatten()
            .and_then(|r| {
                if r.max_qps > 0 {
                    Some(r.max_qps as u64)
                } else {
                    None
                }
            });

        let database_max_qps = catalog
            .get_database_quota(database_id)
            .ok()
            .flatten()
            .and_then(|r| {
                if r.max_qps > 0 {
                    Some(r.max_qps as u64)
                } else {
                    None
                }
            });

        if tenant_max_qps.is_some() || database_max_qps.is_some() {
            Some(QuotaCheckParams {
                tenant_max_qps,
                database_max_qps,
                tenant_id: identity.tenant_id,
                database_id,
            })
        } else {
            None
        }
    };

    let result = state.rate_limiter.check(
        &identity.user_id.to_string(),
        &auth_ctx.org_ids,
        plan_tier,
        operation,
        quota_params.as_ref(),
    );

    if !result.allowed {
        return Err(crate::Error::RateExceeded {
            gate: operation.to_string(),
            detail: format!("rate limited for user {}", identity.user_id),
            retry_after_ms: result.retry_after_secs.saturating_mul(1000),
        });
    }

    Ok(result)
}

#[cfg(test)]
#[path = "guards_tests.rs"]
mod tests;
