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
//! is built locally from the user's current record, then
//! `CredentialStore::prepare_user_update` clones the `StoredUser` with the new
//! roles and the proposer ships the whole record through raft. Followers'
//! appliers reinstall the updated user via `install_replicated_user` — no
//! separate `Add/RemoveRole` variant needed.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, is_stored_superuser, is_superuser_role, require_superuser_for_role,
    require_superuser_for_target,
};
use super::super::role_checks::ensure_another_active_superuser;
use super::support::{parse_role, require_tenant_admin, status};

/// The roles and tenant of user `username` as this statement sees it: a user
/// created earlier in the transaction is visible, one dropped in it is not.
fn current_roles(
    state: &SharedState,
    username: &str,
) -> Result<(Vec<Role>, crate::types::TenantId), DdlError> {
    let user = super::super::role_checks::visible_user_or_missing(state, username)?;
    let roles = user.roles.iter().map(|name| parse_role(name)).collect();
    Ok((roles, crate::types::TenantId::new(user.tenant_id)))
}

async fn propose_user_with_roles(
    state: &SharedState,
    username: &str,
    tenant_id: crate::types::TenantId,
    new_roles: Vec<Role>,
) -> Result<(), DdlError> {
    let base = super::super::role_checks::visible_user_or_missing(state, username)?;
    let stored = state
        .credentials
        .prepare_user_update_from(base, None, Some(new_roles.clone()))
        .map_err(|e| DdlError::new("42704", e.to_string()))?;
    let entry = CatalogEntry::PutUser(Box::new(stored));
    let outcome = propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if outcome.is_durable() {
        super::super::role_checks::confirm_user_roles(state, username, &new_roles, tenant_id)?;
    }
    Ok(())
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
        grant_roles_to_user(state, identity, roles, grantee).await
    } else if super::super::role_checks::role_in_caller_tenant(state, identity, grantee) {
        grant_role_to_role(state, identity, roles, grantee).await
    } else {
        Err(DdlError::new(
            "42704",
            format!("grantee '{grantee}' is not a known user or role"),
        ))
    }
}

async fn grant_roles_to_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    role_names: &[String],
    username: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (mut roles, tenant_id) = current_roles(state, username)?;
    let granted: Vec<Role> = role_names.iter().map(|name| parse_role(name)).collect();
    // A role that is neither built in nor defined in the user's tenant will
    // grant nothing: refuse it by name.
    super::super::role_checks::check_user_roles(state, &granted, tenant_id)?;
    for role in granted {
        super::super::auth_support::require_superuser_for_role(identity, &role)?;
        if !roles.contains(&role) {
            roles.push(role);
        }
    }
    propose_user_with_roles(state, username, tenant_id, roles).await?;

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

async fn revoke_roles_from_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    role_names: &[String],
    target_user: &crate::control::security::catalog::StoredUser,
) -> Result<Vec<DdlResult>, DdlError> {
    let username = target_user.username.as_str();
    let (mut roles, tenant_id) = current_roles(state, username)?;
    let revoked: Vec<Role> = role_names.iter().map(|n| parse_role(n)).collect();
    for role in &revoked {
        require_superuser_for_role(identity, role)?;
        if !roles.contains(role) {
            return Err(DdlError::new(
                "42704",
                format!("user '{username}' does not have role '{role}'"),
            ));
        }
    }
    roles.retain(|r| !revoked.contains(r));
    if is_stored_superuser(target_user) && !roles.iter().any(is_superuser_role) {
        ensure_another_active_superuser(state, username, "revoke superuser from")?;
    }
    propose_user_with_roles(state, username, tenant_id, roles).await?;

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
    let current_parent = state.roles.get_role(child).and_then(|r| r.parent);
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
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::DatabaseSet;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("grant-role.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (dir, state)
    }

    fn tenant_admin(id: u64, username: &str, roles: Vec<Role>) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            id,
            username,
            TenantId::new(1),
            AuthMethod::ScramSha256,
            roles,
            None,
            DatabaseSet::All,
        )
    }

    fn superuser() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(0),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test]
    async fn tenant_admin_cannot_grant_or_revoke_cluster_admin() {
        let (_dir, state) = test_state();
        let secret = uuid::Uuid::new_v4().to_string();
        state
            .credentials
            .create_user("ta", &secret, TenantId::new(1), vec![Role::TenantAdmin])
            .expect("create ta");
        state
            .credentials
            .create_user("alice", &secret, TenantId::new(1), vec![Role::ReadOnly])
            .expect("create alice");
        state
            .credentials
            .create_user(
                "ca_user",
                &secret,
                TenantId::new(1),
                vec![Role::ClusterAdmin],
            )
            .expect("create ca_user");
        state
            .roles
            .create_role("custom_r", TenantId::new(1), None, None)
            .expect("create custom_r");

        let ta = tenant_admin(10, "ta", vec![Role::TenantAdmin]);
        let ta_with_ca = tenant_admin(11, "ta_ca", vec![Role::TenantAdmin, Role::ClusterAdmin]);

        for role_name in ["cluster_admin", "CLUSTER_ADMIN"] {
            for target in ["alice", "ta", "custom_r"] {
                for caller in [&ta, &ta_with_ca] {
                    let err = grant_role(&state, caller, &[role_name.to_string()], target)
                        .await
                        .expect_err("non-superuser must not grant cluster_admin");
                    assert_eq!(err.sqlstate, "42501");
                }
            }
            for target in ["ca_user", "custom_r"] {
                for caller in [&ta, &ta_with_ca] {
                    let err = revoke_role(&state, caller, &[role_name.to_string()], target)
                        .await
                        .expect_err("non-superuser must not revoke cluster_admin");
                    assert_eq!(err.sqlstate, "42501");
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn superuser_can_grant_and_revoke_cluster_admin() {
        let cluster = crate::control::cluster::test_one_node::boot().await;
        let state = &cluster.state;
        let secret = uuid::Uuid::new_v4().to_string();
        state
            .credentials
            .create_user("alice", &secret, TenantId::new(1), vec![Role::ReadOnly])
            .expect("create alice");

        let su = superuser();
        grant_role(state, &su, &["cluster_admin".to_string()], "alice")
            .await
            .expect("superuser can grant cluster_admin");
        let after_grant = state
            .credentials
            .stored_user("alice")
            .expect("alice exists");
        assert!(after_grant.roles.contains(&"cluster_admin".to_string()));

        revoke_role(state, &su, &["cluster_admin".to_string()], "alice")
            .await
            .expect("superuser can revoke cluster_admin");
        let after_revoke = state
            .credentials
            .stored_user("alice")
            .expect("alice exists");
        assert!(!after_revoke.roles.contains(&"cluster_admin".to_string()));

        cluster.shutdown().await;
    }
}
