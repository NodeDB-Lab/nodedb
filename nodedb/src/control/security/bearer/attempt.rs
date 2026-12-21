// SPDX-License-Identifier: BUSL-1.1

//! One bearer-token login attempt and the audit entry it leaves.
//!
//! Every bearer route records through [`BearerAttempt`].
//! A refused token records one `AuthFailure`, and an accepted token records one `AuthSuccess`.
//! Both details carry `method=<method> provider="<name>" sub="<sub>"` in that order.
//! A refusal appends `reason="<reason>"`.
//! The token itself never reaches the audit log.
//!
//! A bearer refusal is audited only: it never feeds the password lockout,
//! the login rate limiter, or the escalation ladder.
//! The `sub` of a refused token is unverified text the client chose.
//! Counting it against the account of that name lets anyone lock out or suspend any account.
//! A refusal after signature checks is a policy refusal, and policy refusals never count either.
//!
//! The audit row of a refusal is bounded per peer, see [`super::refusal_throttle`].
//! The caller's answer to the client does not depend on it.

use crate::control::security::audit::{AuditAuth, AuditEvent};
use crate::control::security::escalation::{
    AuthViolation, ViolationSubject, record_auth_violation,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::TenantId;

/// Longest claimed `sub` a refusal records, in characters.
const MAX_CLAIMED_SUB_CHARS: usize = 256;

/// The detail value for a provider or `sub` the attempt never learned.
const UNKNOWN: &str = "<unknown>";

/// The `auth_metrics` method label every bearer route counts under.
const METRICS_METHOD: &str = "jwt";

/// The bearer route a token arrived on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BearerMethod {
    /// A catalog OIDC provider, created by `CREATE OIDC PROVIDER`.
    OidcBearer,
    /// A static `[auth.jwt]` provider.
    JwtBearer,
}

impl BearerMethod {
    /// The `method=` value of the audit detail.
    pub fn as_str(self) -> &'static str {
        match self {
            BearerMethod::OidcBearer => "oidc_bearer",
            BearerMethod::JwtBearer => "jwt_bearer",
        }
    }
}

/// What one bearer login attempt has learned so far.
pub struct BearerAttempt<'a> {
    method: BearerMethod,
    peer_addr: &'a str,
    session_id: &'a str,
    provider: Option<String>,
    tenant_id: Option<TenantId>,
    claimed_sub: Option<String>,
}

impl<'a> BearerAttempt<'a> {
    /// Start an attempt from `peer_addr`.
    ///
    /// `session_id` is the id the accepted session will carry, or empty for a sessionless route.
    pub fn new(method: BearerMethod, peer_addr: &'a str, session_id: &'a str) -> Self {
        Self {
            method,
            peer_addr,
            session_id,
            provider: None,
            tenant_id: None,
            claimed_sub: None,
        }
    }

    /// Record the provider the token routed to and the tenant that provider is bound to.
    pub fn set_provider(&mut self, name: &str, tenant_id: Option<TenantId>) {
        self.provider = Some(name.to_string());
        self.tenant_id = tenant_id;
    }

    /// Record the `sub` the token claims. An empty `sub` stays unknown.
    pub fn set_claimed_sub(&mut self, sub: &str) {
        if !sub.is_empty() {
            self.claimed_sub = Some(sub.chars().take(MAX_CLAIMED_SUB_CHARS).collect());
        }
    }

    /// Record the refusal as one `AuthFailure`, or count it when its peer is past its row limit.
    pub fn refuse(&self, state: &SharedState, reason: &str) {
        if state.bearer_refusal_throttle.admit(self.peer_addr) {
            let detail = format!(
                "bearer login refused: {} reason={reason:?}",
                self.fields(self.claimed_sub.as_deref())
            );
            record_auth_violation(
                state,
                AuthViolation {
                    subject: ViolationSubject::AuditOnly,
                    tenant_id: self.tenant_id,
                    source: self.peer_addr,
                    detail: &detail,
                },
            );
        }
        state.auth_metrics.record_auth_failure(METRICS_METHOD);
    }

    /// Record the login of `identity` as one `AuthSuccess`.
    ///
    /// `verified_sub` is the `sub` of the verified claims.
    pub fn accept(
        &self,
        state: &SharedState,
        identity: &AuthenticatedIdentity,
        verified_sub: &str,
    ) {
        let sub = (!verified_sub.is_empty()).then_some(verified_sub);
        let detail = format!("bearer login accepted: {}", self.fields(sub));
        state.audit_record_with_auth(
            AuditEvent::AuthSuccess,
            Some(identity.tenant_id),
            None,
            self.peer_addr,
            &detail,
            &AuditAuth {
                user_id: identity.user_id.to_string(),
                user_name: identity.username.clone(),
                session_id: self.session_id.to_string(),
            },
        );
        state.auth_metrics.record_auth_success(METRICS_METHOD);
    }

    /// The `method`, `provider`, and `sub` fields every bearer detail opens with.
    ///
    /// Values are quoted and escaped, so a client-chosen `sub` cannot forge another field.
    fn fields(&self, sub: Option<&str>) -> String {
        format!(
            "method={} provider={} sub={}",
            self.method.as_str(),
            quoted(self.provider.as_deref()),
            quoted(sub)
        )
    }
}

fn quoted(value: Option<&str>) -> String {
    match value {
        Some(value) => format!("{value:?}"),
        None => UNKNOWN.to_string(),
    }
}

#[cfg(test)]
#[path = "attempt_tests.rs"]
mod tests;
