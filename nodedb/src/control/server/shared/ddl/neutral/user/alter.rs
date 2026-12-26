// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `ALTER USER` DDL handler — typed dispatch for every
//! `AlterUserOp`.
//!
//! The self-vs-admin permission gates, per-op `prepare_*` credential
//! mutations, ISO-8601 expiry parsing, session-invalidation reasons,
//! default-database resolution, catalog propose, and `audit_record` run here.
//! The result is [`DdlResult`] / [`DdlError`].
//!
//! Every op writes the whole user record. The record is built under the DDL
//! preparation lock from the user read there, and the superuser-target check
//! runs again on that read, so a concurrent change to the user is kept.

use std::sync::Arc;

use nodedb_sql::ddl_ast::AlterUserOp;

use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredUser;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, is_stored_superuser, is_superuser_role, parse_role, require_superuser_for_role,
    require_superuser_for_target, require_tenant_admin, status,
};
use super::super::role_checks::{
    check_user_roles, confirm_user_roles, ensure_another_active_superuser, visible_user_in,
    visible_user_in_or_missing,
};
use super::super::user_propose::{ProposedUser, propose_user_mutation};
use super::iso8601::parse_iso8601_to_unix;

fn is_admin_identity(identity: &AuthenticatedIdentity) -> bool {
    identity.is_superuser || identity.has_role(&Role::TenantAdmin)
}

/// Resolve an `ALTER USER` target when non-admin callers may alter only their
/// own local account (bound by `user_id`, excluding OIDC bearer sessions), and
/// non-superusers may never alter a superuser account.
fn resolve_self_or_admin_target(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    username: &str,
) -> Result<StoredUser, DdlError> {
    let target = if is_admin_identity(identity) {
        visible_user_in_or_missing(state, identity, username)?
    } else {
        visible_user_in(state, identity, username)
            .filter(|u| is_own_account(identity, u.user_id, &u.username))
            .ok_or_else(|| {
                DdlError::new(
                    "42501",
                    "permission denied: can only alter your own user, or be superuser/tenant_admin",
                )
            })?
    };
    require_superuser_for_target(identity, &target, "alter")?;
    Ok(target)
}

/// Resolve an `ALTER USER` target for admin-only operations.
fn resolve_admin_target(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    username: &str,
    action: &str,
) -> Result<StoredUser, DdlError> {
    require_tenant_admin(identity, action)?;
    let target = visible_user_in_or_missing(state, identity, username)?;
    require_superuser_for_target(identity, &target, "alter")?;
    Ok(target)
}

/// ALTER USER <name> ... — typed dispatch for all AlterUserOp forms.
pub async fn alter_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    username: &str,
    op: &AlterUserOp,
) -> Result<Vec<DdlResult>, DdlError> {
    if username.is_empty() {
        return Err(DdlError::new(
            "42601",
            "syntax: ALTER USER <name> SET PASSWORD '<password>' | SET ROLE <role> | MUST CHANGE PASSWORD | PASSWORD NEVER EXPIRES | PASSWORD EXPIRES ...",
        ));
    }

    match op {
        AlterUserOp::SetPassword { password } => {
            if !is_admin_identity(identity) && password.is_empty() {
                let _ = resolve_self_or_admin_target(state, identity, username)?;
            }
            if password.is_empty() {
                return Err(DdlError::new(
                    "42601",
                    "password must be a non-empty single-quoted string",
                ));
            }
            let target = resolve_self_or_admin_target(state, identity, username)?;
            // The password hash is built before the DDL preparation lock. It is
            // built again under the lock only when the user changed in between.
            // Argon2 is CPU-bound, so it runs off the async worker.
            let credentials = Arc::clone(&state.credentials);
            let (base, new_password) = (target.clone(), password.clone());
            let prepared = tokio::task::spawn_blocking(move || {
                credentials.prepare_user_update_from(base, Some(new_password.as_str()), None)
            })
            .await
            .map_err(|e| DdlError::internal(format!("password hashing task failed: {e}")))?
            .map_err(|e| DdlError::from_error(&e))?;
            // Password change — no role/access change; no invalidation.
            propose_alter(state, identity, &target, |base| {
                if base == target {
                    return Ok(prepared);
                }
                // The user changed since the read. The new password carries
                // over onto the user as it is now, with no second hash under
                // the lock. `is_service_account` cannot differ for one id.
                Ok(StoredUser {
                    scram_salted_password: prepared.scram_salted_password,
                    scram_salt: prepared.scram_salt,
                    password_hash: prepared.password_hash,
                    password_expires_at: prepared.password_expires_at,
                    must_change_password: prepared.must_change_password,
                    password_changed_at: prepared.password_changed_at,
                    updated_at: prepared.updated_at,
                    ..base
                })
            })
            .await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("changed password for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }

        AlterUserOp::SetRole { role } => {
            require_tenant_admin(identity, "change roles")?;
            if role.is_empty() {
                return Err(DdlError::new("42601", "expected role name after SET ROLE"));
            }
            let parsed_role: Role = parse_role(role);
            require_superuser_for_role(identity, &parsed_role)?;
            let target = visible_user_in_or_missing(state, identity, username)?;
            if is_own_account(identity, target.user_id, &target.username) && !identity.is_superuser
            {
                return Err(DdlError::new("42501", "cannot change your own role"));
            }
            require_superuser_for_target(identity, &target, "alter")?;
            let new_roles = vec![parsed_role.clone()];
            let proposed = propose_alter(state, identity, &target, |base| {
                set_role_plan(state, base, &new_roles)
            })
            .await?;
            if proposed.applied {
                let tenant_id = crate::types::TenantId::new(proposed.stored.tenant_id);
                confirm_user_roles(state, username, &new_roles, tenant_id)?;
            }

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("set role '{parsed_role}' for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }

        AlterUserOp::MustChangePassword => {
            let target =
                resolve_admin_target(state, identity, username, "set must_change_password")?;
            propose_alter(state, identity, &target, |base| {
                Ok(state
                    .credentials
                    .prepare_set_must_change_password_from(base, true))
            })
            .await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("set must_change_password for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }

        AlterUserOp::PasswordNeverExpires => {
            let target = resolve_admin_target(state, identity, username, "set password expiry")?;
            propose_alter(state, identity, &target, |base| {
                Ok(state
                    .credentials
                    .prepare_set_password_expires_at_from(base, 0))
            })
            .await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("set PASSWORD NEVER EXPIRES for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }

        AlterUserOp::PasswordExpiresAt { iso8601 } => {
            require_tenant_admin(identity, "set password expiry")?;
            let expires_at = parse_iso8601_to_unix(iso8601).map_err(|e| {
                DdlError::new(
                    "22007",
                    format!("invalid ISO-8601 datetime '{iso8601}': {e}"),
                )
            })?;
            let target = resolve_admin_target(state, identity, username, "set password expiry")?;
            propose_alter(state, identity, &target, |base| {
                Ok(state
                    .credentials
                    .prepare_set_password_expires_at_from(base, expires_at))
            })
            .await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("set PASSWORD EXPIRES '{iso8601}' for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }

        AlterUserOp::PasswordExpiresInDays { days } => {
            require_tenant_admin(identity, "set password expiry")?;
            if *days == 0 {
                return Err(DdlError::new(
                    "22003",
                    "PASSWORD EXPIRES IN requires a positive day count",
                ));
            }
            let expires_at = crate::control::security::time::now_secs()
                .saturating_add((*days as u64).saturating_mul(86400));
            let target = resolve_admin_target(state, identity, username, "set password expiry")?;
            propose_alter(state, identity, &target, |base| {
                Ok(state
                    .credentials
                    .prepare_set_password_expires_at_from(base, expires_at))
            })
            .await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("set PASSWORD EXPIRES IN {days} DAYS for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }

        AlterUserOp::SetDefaultDatabase { db_name } => {
            // Users can set their own default database; admin can set for others.
            let target = resolve_self_or_admin_target(state, identity, username)?;
            if db_name.is_empty() {
                return Err(DdlError::new(
                    "42601",
                    "syntax: ALTER USER <name> SET DEFAULT DATABASE <db_name>",
                ));
            }
            // Resolve the database name to an ID via the system catalog.
            let catalog = state.credentials.catalog();
            let db_id = catalog
                .get_database_id_by_name(db_name)
                .map_err(|e| DdlError::from_error_in_context("catalog lookup", &e))?
                .ok_or_else(|| {
                    DdlError::new("42704", format!("database '{db_name}' does not exist"))
                })?;
            propose_alter(state, identity, &target, |base| {
                Ok(state
                    .credentials
                    .prepare_set_default_database_from(base, db_id.as_u64()))
            })
            .await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("set default database '{db_name}' for user '{username}'"),
            );
            Ok(status("ALTER USER"))
        }
    }
}

/// `base` holding exactly `new_roles`. Runs on the record read under the
/// DDL preparation lock, so the last-superuser and role checks see the state
/// the entry commits against.
fn set_role_plan(
    state: &SharedState,
    base: StoredUser,
    new_roles: &[Role],
) -> Result<StoredUser, DdlError> {
    if is_stored_superuser(&base) && !new_roles.iter().any(is_superuser_role) {
        ensure_another_active_superuser(state, &base.username, "demote")?;
    }
    check_user_roles(
        state,
        new_roles,
        crate::types::TenantId::new(base.tenant_id),
    )?;
    state
        .credentials
        .prepare_user_update_from(base, None, Some(new_roles.to_vec()))
        .map_err(|e| DdlError::from_error(&e))
}

/// Rewrite `target` with `build` under the DDL preparation lock. `build`
/// gets the user read there, after the superuser-target check passes on it.
/// The apply installs the user and notifies its sessions through
/// `post_apply::user::put`.
async fn propose_alter<F>(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    target: &StoredUser,
    build: F,
) -> Result<ProposedUser, DdlError>
where
    F: FnOnce(StoredUser) -> Result<StoredUser, DdlError>,
{
    propose_user_mutation(state, target, |base| {
        require_superuser_for_target(identity, base, "alter")?;
        build(base.clone())
    })
    .await
}

#[cfg(test)]
#[path = "alter_tests.rs"]
mod tests;
