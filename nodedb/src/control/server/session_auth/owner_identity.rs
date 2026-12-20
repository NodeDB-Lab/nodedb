// SPDX-License-Identifier: BUSL-1.1

//! Live identity resolution for stored object owners (schedules, materialized views).

use nodedb_types::id::DatabaseId;

use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, CatalogPrincipal};
use crate::control::security::session_identity::build_owner_database_set;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::{check_blacklist, check_lockdown};

/// Resolve a stored object owner's live identity from `state.credentials`.
///
/// Fails closed with [`crate::Error::RejectedAuthz`] if the owner does not
/// exist, is inactive, belongs to another tenant (unless superuser), or is
/// blocked by lockdown or the user blacklist. Preserves live `is_superuser`,
/// roles, and `accessible_databases` so RLS policies apply to the owner
/// identically to direct queries.
pub(crate) fn resolve_live_owner_identity(
    state: &SharedState,
    owner: &str,
    expected_tenant: TenantId,
    subject: &str,
    surface: &str,
) -> crate::Result<AuthenticatedIdentity> {
    let deny = |reason: String| crate::Error::RejectedAuthz {
        tenant_id: expected_tenant,
        resource: reason,
    };

    let user = state
        .credentials
        .get_user_including_inactive(owner)
        .ok_or_else(|| deny(format!("{subject} owner '{owner}' does not exist")))?;

    if !user.is_active {
        return Err(deny(format!("{subject} owner '{owner}' is inactive")));
    }

    if !user.is_superuser && user.tenant_id != expected_tenant {
        return Err(deny(format!(
            "{subject} owner '{owner}' does not belong to tenant {}",
            expected_tenant.as_u64()
        )));
    }

    let default_database =
        (user.default_database_id != 0).then(|| DatabaseId::new(user.default_database_id));
    let accessible_databases = build_owner_database_set(state, &user);

    let identity = AuthenticatedIdentity::from_catalog_principal(CatalogPrincipal {
        user_id: user.user_id,
        username: user.username,
        tenant_id: expected_tenant,
        auth_method: AuthMethod::Trust,
        roles: user.roles,
        is_superuser: user.is_superuser,
        default_database,
        accessible_databases,
    });
    // The object acts on behalf of its owner. Lockdown and the ban list bind
    // it as they bind the owner's own session.
    check_lockdown(state, &identity, surface)?;
    check_blacklist(state, &identity, surface)?;
    Ok(identity)
}
