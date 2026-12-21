// SPDX-License-Identifier: BUSL-1.1

//! Refuse an external identity that resolved to an undefined custom role.
//!
//! A JWT or OIDC login takes its roles from the identity provider: the
//! token's claims, remapped by `[auth.jwt]`, or the provider's claim-mapping
//! rules. A resolved name that is not built in parses to a custom role, and a
//! custom role grants something only while it is defined in the tenant the
//! provider is bound to. An identity holding an undefined role would hold
//! nothing, and a just-in-time provisioned record would store it. So the
//! login is refused with a typed error naming the role, before anything is
//! provisioned.
//!
//! The bearer route that called the policy records the refusal.
//! It writes one `AuthFailure` with the provider, the peer address, and this error as the reason.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::role_assignment::{self, RoleRefusal};
use crate::control::state::SharedState;

/// Refuse `identity` when any of its roles is neither built in nor defined
/// in its tenant.
pub fn refuse_undefined_roles(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> crate::Result<()> {
    let tenant_id = identity.tenant_id;
    let checked = role_assignment::check_assignable(&identity.roles, tenant_id.as_u64(), |name| {
        state
            .roles
            .get_role(name)
            .map(|role| role.tenant_id.as_u64())
    });
    let Err(refusal) = checked else {
        return Ok(());
    };
    let role = match refusal {
        RoleRefusal::Undefined { name } => name,
        other => other.to_string(),
    };
    Err(crate::Error::ExternalRoleUndefined {
        subject: identity.username.clone(),
        role,
        tenant_id: tenant_id.as_u64(),
    })
}

#[cfg(test)]
#[path = "roles_tests.rs"]
mod tests;
