// SPDX-License-Identifier: BUSL-1.1

//! [`record_auth_violation`] — the one place an authentication or
//! authorization violation is recorded.
//!
//! Every rejection must call this instead of writing a bare
//! `audit_record(AuditEvent::AuthFailure, ...)`, so the audit entry and the
//! escalation counter can never drift apart: one site adds a violation,
//! every site gets both effects.
//!
//! The verdict an escalation produces is an account-status change, and it is
//! persisted the same way any other auth-user status change is — onto the
//! `_system.auth_users` record, which [`check_blacklist`](crate::control::server::session_auth::guards::check_blacklist)
//! consults on every subsequent request — and replicated as a
//! [`CatalogEntry::PutAuthUser`]. A suspension that lived only in a
//! process-local map evaporates on restart, which is a security control
//! that silently stops working.

use crate::control::security::catalog::StoredAuthUser;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use crate::control::server::shared::ddl::result::DdlError;
use tracing::warn;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::audit::AuditEvent;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::blacklist::store::user_entry_id;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jit::auth_user::{
    EscalationVerdict, LOCAL_PROVIDER, namespaced_auth_user_key,
};
use crate::control::state::SharedState;
use crate::types::TenantId;

/// Who a violation is attributed to.
pub enum ViolationSubject<'a> {
    /// A resolved identity. Internal-service identities are audited but never
    /// escalated — server-owned work (triggers, Raft apply, CRDT sync,
    /// scheduler, replay) must not be able to suspend itself, matching the
    /// exemption the blacklist, risk, and rate-limit guards already apply.
    Identity(&'a AuthenticatedIdentity),
    /// A pre-identity failure that names a principal — SCRAM, cleartext
    /// password, trust-mode, and certificate rejections all reach this before
    /// an `AuthenticatedIdentity` exists. The name is resolved against the
    /// credential store; a name that matches no user is audited only, so an
    /// attacker cannot mint tracker entries (or escalate anybody) with names
    /// nobody owns.
    Username(&'a str),
    /// Record the audit entry and nothing else. Used where no principal is
    /// attributable, and where the rejection *is* the previous verdict being
    /// enforced (an already-suspended account, a blacklisted org) — counting
    /// those lets a client in a retry loop drive the ladder from its own
    /// rejections.
    AuditOnly,
}

/// One authentication or authorization violation.
pub struct AuthViolation<'a> {
    /// Who the violation is attributed to.
    pub subject: ViolationSubject<'a>,
    /// Tenant, when the rejection happened after tenant resolution.
    pub tenant_id: Option<TenantId>,
    /// Audit `source` — the peer address for every transport that has one.
    pub source: &'a str,
    /// Audit `detail`.
    pub detail: &'a str,
}

/// Record the audit entry for `violation` and, when it is attributable to a
/// real account and the operator enabled `[auth.escalation]`, count it toward
/// auto-suspension / auto-ban.
pub fn record_auth_violation(state: &SharedState, violation: AuthViolation<'_>) {
    state.audit_record(
        AuditEvent::AuthFailure,
        violation.tenant_id,
        violation.source,
        violation.detail,
    );

    if !state.escalation.is_enabled() {
        return;
    }

    let Some(subject) = resolve(state, &violation.subject) else {
        return;
    };

    // An account already sitting on a verdict does not climb the ladder from
    // requests that verdict is refusing. The next rung is reached only after
    // an operator restores the account and it re-offends — which is what
    // "N suspensions, then a ban" means.
    if state
        .auth_users
        .get_status(&subject.user_id)
        .is_some_and(AuthStatus::is_blocked)
    {
        return;
    }

    let Some(escalation) = state.escalation.record_violation(&subject.user_id) else {
        return;
    };

    let verdict = EscalationVerdict {
        user_id: subject.user_id,
        username: subject.username,
        tenant_id: subject.tenant_id,
        provider: subject.provider,
        status: escalation.status,
        suspensions: escalation.suspensions,
    };

    // Install locally first. This is deliberately the reverse of the DDL
    // ordering used by `PutApiKey` and friends, which propose first and write
    // directly only when there is no cluster: a security verdict must take
    // effect on the node that reached it even if the propose is buffered by
    // an open transactional-DDL block, refused because this node is not the
    // metadata leader, or times out.
    let stored = match state.auth_users.apply_escalation(verdict) {
        Ok(stored) => stored,
        Err(e) => {
            warn!(
                user_id = %subject.log_id,
                error = %e,
                "escalation verdict could not be persisted to the auth-user record"
            );
            return;
        }
    };

    replicate_verdict(state, stored, subject.log_id);
}

/// Propose the locally installed `verdict` on its own task.
///
/// The authentication paths that record a violation are synchronous and hold
/// no proposer budget: the verdict already binds this node, so its
/// replication runs off the rejected request. The task has no connection
/// scope, so an open transactional-DDL block never buffers it.
fn replicate_verdict(state: &SharedState, verdict: StoredAuthUser, log_id: String) {
    let owner = match state.self_arc() {
        Ok(owner) => owner,
        Err(e) => {
            warn!(
                user_id = %log_id,
                error = %e,
                "escalation verdict persisted locally but could not be replicated"
            );
            return;
        }
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        warn!(
            user_id = %log_id,
            "escalation verdict persisted locally but could not be replicated: \
             no tokio runtime runs on this thread"
        );
        return;
    };
    runtime.spawn(async move {
        if let Err(e) = propose_verdict(&owner, verdict).await {
            warn!(
                user_id = %log_id,
                error = %e.message,
                "escalation verdict persisted locally but could not be replicated"
            );
        }
    });
}

/// Apply the verdict's fields to the record read under the preparation lock,
/// so a concurrent change to the account stays.
async fn propose_verdict(state: &SharedState, verdict: StoredAuthUser) -> Result<(), DdlError> {
    propose_rewrite(
        state,
        |catalog| {
            Ok(Some(
                catalog
                    .get_auth_user(&verdict.id)?
                    .unwrap_or_else(|| verdict.clone()),
            ))
        },
        DdlError::internal("the escalated account has no record"),
        |row| {
            row.status = verdict.status.clone();
            row.is_active = verdict.is_active;
            row.escalation_suspensions = row
                .escalation_suspensions
                .max(verdict.escalation_suspensions);
            Ok(Vec::new())
        },
        |row| CatalogEntry::PutAuthUser(Box::new(row)),
    )
    .await
    .map(|_| ())
}

/// The account an escalation applies to.
struct EscalationTarget {
    user_id: String,
    username: String,
    tenant_id: TenantId,
    provider: String,
    /// Copy of `user_id` retained for logging after the fields are moved into
    /// the verdict.
    log_id: String,
}

/// Resolve a subject to an account, or `None` when the violation is not
/// attributable and must be audited only.
fn resolve(state: &SharedState, subject: &ViolationSubject<'_>) -> Option<EscalationTarget> {
    match subject {
        ViolationSubject::Identity(identity) => {
            if identity.is_internal_service() {
                return None;
            }
            let provider = identity.auth_user_provider().to_string();
            let subject_id = user_entry_id(identity.user_id, &identity.username);
            let user_id =
                namespaced_auth_user_key(identity.tenant_id.as_u64(), &provider, &subject_id);
            Some(EscalationTarget {
                log_id: user_id.clone(),
                user_id,
                username: identity.username.clone(),
                tenant_id: identity.tenant_id,
                provider,
            })
        }
        ViolationSubject::Username(username) => {
            let user = state.credentials.get_user(username)?;
            let provider = LOCAL_PROVIDER.to_string();
            let subject_id = user.user_id.to_string();
            let user_id = namespaced_auth_user_key(user.tenant_id.as_u64(), &provider, &subject_id);
            Some(EscalationTarget {
                log_id: user_id.clone(),
                user_id,
                username: user.username,
                tenant_id: user.tenant_id,
                provider,
            })
        }
        ViolationSubject::AuditOnly => None,
    }
}

#[cfg(test)]
#[path = "violation_tests.rs"]
mod tests;
