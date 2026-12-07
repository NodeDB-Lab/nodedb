// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP USER` DDL handler.
//!
//! Ownership of every object the user owns (all owner-bearing kinds, not
//! only collections) is reassigned to the tenant admin, and every grant
//! made to the user is revoked, BEFORE the user row is removed — so no
//! dangling `owner → user` or `permission.grantee → user` reference can
//! survive the drop and brick the next boot's catalog integrity check.
//! The reassignment is fail-closed: if it errors, the user is not
//! dropped. See [`super::reassign_owned`].

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, is_stored_superuser, require_superuser_for_target, require_tenant_admin,
    status, strip_if_exists,
};
use super::reassign_owned::reassign_owned_and_sweep_grants;
use super::tenant_purge::purge_owned_for_tenant_teardown;

/// How a dropped user's owned objects were disposed of, for the audit trail.
enum OwnershipDisposition {
    /// Objects were reassigned to the named tenant administrator.
    Reassigned(String),
    /// The user owned nothing that required reassignment.
    NoneOwned,
    /// Tenant teardown purged the given number of owned objects outright.
    Purged(usize),
}

/// DROP USER [IF EXISTS] <name>
pub async fn drop_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    drop_user_inner(state, identity, parts, false).await
}

/// Remove the lifecycle administrator while its tenant is being dropped.
pub(in crate::control::server::shared::ddl::neutral) async fn drop_tenant_admin(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    drop_user_inner(state, identity, parts, true).await
}

async fn drop_user_inner(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
    tenant_teardown: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop users")?;

    let (if_exists, parts) = strip_if_exists(parts, 2);

    if parts.len() < 3 {
        return Err(DdlError::new(
            "42601",
            "syntax: DROP USER [IF EXISTS] <name>",
        ));
    }

    let username = parts[2];

    if !matches!(identity.auth_method, AuthMethod::OidcBearer) && username == identity.username {
        return Err(DdlError::new("42501", "cannot drop your own user"));
    }

    // The user as this statement sees it: created earlier in the
    // transaction counts, dropped earlier in it does not.
    let visible = super::super::role_checks::visible_user_in(state, identity, username);

    // Pre-check existence so a DROP USER on a missing user is a
    // clean error that doesn't touch raft.
    let Some(target) = visible else {
        // `IF EXISTS`: dropping a missing user is a no-op success.
        if if_exists {
            return Ok(status("DROP USER"));
        }
        return Err(DdlError::new(
            "42704",
            format!("user '{username}' does not exist"),
        ));
    };

    if is_own_account(identity, target.user_id, &target.username) {
        return Err(DdlError::new("42501", "cannot drop your own user"));
    }
    require_superuser_for_target(identity, &target, "drop")?;

    // Look up user's tenant before dropping (for ownership reassignment).
    let user_tenant = crate::types::TenantId::new(target.tenant_id);

    let authoritative_admin = state
        .credentials
        .catalog()
        .authoritative_tenant_admin(user_tenant.as_u64())
        .map_err(|e| DdlError::from_error_in_context("load tenant administrator", &e))?;
    if !tenant_teardown && authoritative_admin.as_deref() == Some(username) {
        return Err(DdlError::new(
            "55006",
            format!("cannot drop user '{username}': it is the authoritative tenant administrator"),
        ));
    }
    if is_stored_superuser(&target) {
        super::super::role_checks::ensure_another_active_superuser(state, username, "drop")?;
    }

    // Reassign every object owned by the user (all owner-bearing
    // kinds) to the tenant admin, and revoke every grant made to the
    // user, BEFORE removing the user row. Fail-closed: any error here
    // aborts the drop, because a partially-reassigned-then-deleted user
    // is exactly the dangling-reference bug this guards against.
    //
    // During tenant teardown the owned objects are purged outright (the
    // tenant is going away), so the audit trail must record the destructive
    // purge — not misreport it as "nothing owned" the way the reassign path's
    // `None` does.
    let disposition = if tenant_teardown {
        OwnershipDisposition::Purged(
            purge_owned_for_tenant_teardown(state, username, user_tenant).await?,
        )
    } else {
        match reassign_owned_and_sweep_grants(state, username, user_tenant).await? {
            Some(admin_name) => OwnershipDisposition::Reassigned(admin_name),
            None => OwnershipDisposition::NoneOwned,
        }
    };

    // `DropUser` fully removes the identity record on every node —
    // in-memory cache and redb catalog — so the username is freed
    // for reuse. A soft-delete tombstone will block a later
    // `CREATE USER` of the same name.
    let entry = crate::control::catalog_entry::CatalogEntry::DropUser {
        username: username.to_string(),
    };
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    let detail = match disposition {
        OwnershipDisposition::Reassigned(admin_name) => {
            format!("dropped user '{username}' (ownership reassigned to '{admin_name}')")
        }
        OwnershipDisposition::NoneOwned => {
            format!("dropped user '{username}' (no owned objects required reassignment)")
        }
        OwnershipDisposition::Purged(purged) => {
            format!("dropped user '{username}' (tenant teardown purged {purged} owned object(s))")
        }
    };
    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &detail,
    );
    Ok(status("DROP USER"))
}
