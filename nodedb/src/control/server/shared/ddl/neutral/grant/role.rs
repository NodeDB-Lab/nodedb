// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `GRANT/REVOKE ROLE x TO/FROM user` handlers.
//!
//! The tenant-admin gate, superuser-grant guard, self-superuser-revoke guard,
//! grantee resolution, role-list mutation, `prepare_user_update`, catalog
//! propose + single-node fallback, `install_replicated_user`, the role-to-role
//! `set_role_parent` delegation, and `audit_record` run here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].
//!
//! Reuses the existing `CatalogEntry::PutUser` variant. The mutated role list
//! is built from the user's record read under the DDL preparation lock, then
//! `CredentialStore::prepare_user_update_from` clones the `StoredUser` with
//! the new roles and the proposer ships the whole record through raft. The
//! role checks run on that same record, so a concurrent GRANT or REVOKE is
//! never overwritten. Followers' appliers reinstall the updated user via
//! `install_replicated_user` — no separate `Add/RemoveRole` variant needed.

use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredUser;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, is_stored_superuser, is_superuser_role, require_superuser_for_role,
    require_superuser_for_target,
};
use super::super::role_checks::{check_user_roles, ensure_another_active_superuser};
use super::super::user_propose::{confirm_role_delta, propose_user_mutation};
use super::support::{parse_role, require_tenant_admin, status};

/// The roles `user` holds.
fn held_roles(user: &StoredUser) -> Vec<Role> {
    user.roles.iter().map(|name| parse_role(name)).collect()
}

/// `base` with every role in `granted` added, and its new role list.
///
/// Runs on the record read under the DDL preparation lock: every check here
/// sees the state the entry commits against.
fn grant_plan(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    base: &StoredUser,
    granted: &[Role],
) -> Result<(StoredUser, Vec<Role>), DdlError> {
    require_superuser_for_target(identity, base, "grant roles to")?;
    // A role that is neither built in nor defined in the user's tenant will
    // grant nothing: refuse it by name.
    check_user_roles(state, granted, TenantId::new(base.tenant_id))?;
    let mut roles = held_roles(base);
    for role in granted {
        require_superuser_for_role(identity, role)?;
        if !roles.contains(role) {
            roles.push(role.clone());
        }
    }
    let stored = state
        .credentials
        .prepare_user_update_from(base.clone(), None, Some(roles.clone()))
        .map_err(|e| DdlError::new("42704", e.to_string()))?;
    Ok((stored, roles))
}

/// `base` with every role in `revoked` removed, and its new role list.
///
/// Runs on the record read under the DDL preparation lock: every check here
/// sees the state the entry commits against.
fn revoke_plan(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    base: &StoredUser,
    revoked: &[Role],
) -> Result<(StoredUser, Vec<Role>), DdlError> {
    require_superuser_for_target(identity, base, "revoke roles from")?;
    let username = base.username.as_str();
    let mut roles = held_roles(base);
    for role in revoked {
        require_superuser_for_role(identity, role)?;
        if !roles.contains(role) {
            return Err(DdlError::new(
                "42704",
                format!("user '{username}' does not have role '{role}'"),
            ));
        }
    }
    roles.retain(|r| !revoked.contains(r));
    if is_stored_superuser(base) && !roles.iter().any(is_superuser_role) {
        ensure_another_active_superuser(state, username, "revoke superuser from")?;
    }
    let stored = state
        .credentials
        .prepare_user_update_from(base.clone(), None, Some(roles.clone()))
        .map_err(|e| DdlError::new("42704", e.to_string()))?;
    Ok((stored, roles))
}

/// `GRANT <role>[, ...] TO <grantee>`.
///
/// The grantee is resolved to a user or a custom role. For a user, every
/// listed role is added to the user's role set. For a role, the single
/// listed role becomes the grantee's inheritance parent (role-to-role
/// membership) — the role hierarchy permits one parent, so granting more
/// than one role to a role is rejected.
pub async fn grant_role(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    roles: &[String],
    grantee: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "grant roles")?;
    if roles.is_empty() {
        return Err(DdlError::new("42601", "GRANT: missing role name"));
    }
    for name in roles {
        require_superuser_for_role(identity, &parse_role(name))?;
    }

    if let Some(target_user) = super::super::role_checks::visible_user_in(state, identity, grantee)
    {
        require_superuser_for_target(identity, &target_user, "grant roles to")?;
        grant_roles_to_user(state, identity, roles, &target_user).await
    } else if super::super::role_checks::role_in_caller_tenant(state, identity, grantee) {
        grant_role_to_role(state, identity, roles, grantee).await
    } else {
        Err(DdlError::new(
            "42704",
            format!("grantee '{grantee}' is not a known user or role"),
        ))
    }
}

pub(super) async fn grant_roles_to_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    role_names: &[String],
    target_user: &StoredUser,
) -> Result<Vec<DdlResult>, DdlError> {
    let username = target_user.username.as_str();
    let granted: Vec<Role> = role_names.iter().map(|name| parse_role(name)).collect();
    let proposed = propose_user_mutation(state, target_user, |base| {
        let (stored, _) = grant_plan(state, identity, base, &granted)?;
        Ok(stored)
    })
    .await?;
    confirm_role_delta(state, &proposed, &granted, &[])?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "granted role(s) {} to user '{username}'",
            role_names.join(", ")
        ),
    );

    Ok(status("GRANT"))
}

async fn grant_role_to_role(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    role_names: &[String],
    child: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    if role_names.len() != 1 {
        return Err(DdlError::new(
            "0A000",
            "a role can inherit from only one parent role; grant one role at a time",
        ));
    }
    let parent = &role_names[0];
    super::super::auth_support::require_superuser_for_role(identity, &parse_role(parent))?;
    super::super::role::set_role_parent(state, child, Some(parent)).await?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("granted role '{parent}' to role '{child}'"),
    );

    Ok(status("GRANT"))
}

/// `REVOKE <role>[, ...] FROM <grantee>`.
pub async fn revoke_role(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    roles: &[String],
    grantee: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "revoke roles")?;
    if roles.is_empty() {
        return Err(DdlError::new("42601", "REVOKE: missing role name"));
    }

    // Reject self-superuser revocation before resolving the grantee — an
    // admin must not be able to strip their own superuser role even if the
    // grantee name does not resolve to a stored user record.
    let revokes_superuser = roles.iter().any(|r| is_superuser_role(&parse_role(r)));
    if !matches!(identity.auth_method, AuthMethod::OidcBearer)
        && grantee == identity.username
        && revokes_superuser
    {
        return Err(DdlError::new(
            "42501",
            "cannot revoke your own superuser role",
        ));
    }
    for name in roles {
        require_superuser_for_role(identity, &parse_role(name))?;
    }

    if let Some(target_user) = super::super::role_checks::visible_user_in(state, identity, grantee)
    {
        if is_own_account(identity, target_user.user_id, &target_user.username) && revokes_superuser
        {
            return Err(DdlError::new(
                "42501",
                "cannot revoke your own superuser role",
            ));
        }
        require_superuser_for_target(identity, &target_user, "revoke roles from")?;
        revoke_roles_from_user(state, identity, roles, &target_user).await
    } else if super::super::role_checks::role_in_caller_tenant(state, identity, grantee) {
        revoke_role_from_role(state, identity, roles, grantee).await
    } else {
        Err(DdlError::new(
            "42704",
            format!("grantee '{grantee}' is not a known user or role"),
        ))
    }
}

pub(super) async fn revoke_roles_from_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    role_names: &[String],
    target_user: &StoredUser,
) -> Result<Vec<DdlResult>, DdlError> {
    let username = target_user.username.as_str();
    let revoked: Vec<Role> = role_names.iter().map(|n| parse_role(n)).collect();
    let proposed = propose_user_mutation(state, target_user, |base| {
        let (stored, _) = revoke_plan(state, identity, base, &revoked)?;
        Ok(stored)
    })
    .await?;
    confirm_role_delta(state, &proposed, &[], &revoked)?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "revoked role(s) {} from user '{username}'",
            role_names.join(", ")
        ),
    );

    Ok(status("REVOKE"))
}

async fn revoke_role_from_role(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    role_names: &[String],
    child: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    if role_names.len() != 1 {
        return Err(DdlError::new(
            "0A000",
            "a role inherits from at most one parent role; revoke one role at a time",
        ));
    }
    let parent = &role_names[0];
    require_superuser_for_role(identity, &parse_role(parent))?;
    let current_parent = super::super::role_checks::visible_roles(state)
        .get(child)
        .and_then(|r| r.parent.clone());
    if current_parent.as_deref() != Some(parent.as_str()) {
        return Err(DdlError::new(
            "42704",
            format!("role '{child}' does not inherit from '{parent}'"),
        ));
    }
    super::super::role::set_role_parent(state, child, None).await?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("revoked role '{parent}' from role '{child}'"),
    );

    Ok(status("REVOKE"))
}

#[cfg(test)]
#[path = "role_tests.rs"]
mod tests;
