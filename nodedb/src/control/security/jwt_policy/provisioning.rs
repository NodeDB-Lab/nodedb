// SPDX-License-Identifier: BUSL-1.1

//! JIT provisioning of externally authenticated users from verified JWTs.
//!
//! `[auth.jwt] jit_provisioning` turns the machinery on: on every verified
//! bearer token the subject gets an `_system.auth_users` record, created on
//! first sight and touched afterwards. `jit_sync_claims` decides whether each
//! subsequent request also re-syncs the claim-derived fields (email, status,
//! roles, groups) onto that record, or whether the record keeps whatever it was
//! provisioned with.
//!
//! With `jit_provisioning = false` nothing here writes: the JWT path leaves the
//! auth-user store alone, which is what a deployment with pre-provisioned users
//! depends on. `jit_sync_claims` therefore only has an effect while
//! provisioning is enabled — it is the sync half of the same feature.
//!
//! The provisioned record's status gates the request: a user whose record is
//! deactivated or carries a blocking status is refused even though the token
//! itself verified.

use crate::config::auth::JwtAuthConfig;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::jit::auth_user::AuthUserStore;
use crate::control::security::jit::provisioner::{JitConfig, provision_from_jwt};
use crate::control::security::jwt::JwtClaims;
use crate::control::security::org::store::OrgStore;
use crate::types::TenantId;

/// Provision (or refresh) the auth-user record for a verified token and refuse
/// the request when the resulting account status blocks access.
///
/// The record's `provider` field is the token's verified issuer, so both bearer
/// routes attribute a user to the same provider string.
pub fn provision_and_check_status(
    auth_users: &AuthUserStore,
    orgs: Option<&OrgStore>,
    config: &JwtAuthConfig,
    claims: &JwtClaims,
    tenant_id: TenantId,
) -> crate::Result<()> {
    if !config.jit_provisioning {
        return Ok(());
    }

    let jit = JitConfig {
        enabled: true,
        sync_claims: config.jit_sync_claims,
    };
    let status = provision_from_jwt(auth_users, claims, &claims.iss, tenant_id, &jit, orgs)?;

    match status {
        AuthStatus::Active | AuthStatus::Restricted | AuthStatus::ReadOnly => Ok(()),
        AuthStatus::Suspended
        | AuthStatus::Banned
        | AuthStatus::PendingVerification
        | AuthStatus::PendingDeletion
        | AuthStatus::Deactivated => Err(crate::Error::RejectedAuthz {
            tenant_id,
            resource: format!("account is {status}"),
        }),
    }
}

#[cfg(test)]
#[path = "provisioning_tests.rs"]
mod tests;
