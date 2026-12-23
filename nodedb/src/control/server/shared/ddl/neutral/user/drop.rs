// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP USER` DDL handler.
//!
//! Existence, tenant-admin protection, last-superuser / two-person-mode checks,
//! owned-object reassignment, grant revocation, and `DropUser` are planned and
//! committed in one `propose_catalog_batch_async` batch under the DDL
//! preparation lock and cluster lease. This prevents concurrent drops of the
//! last two superusers from leaving zero superusers and prevents dangling
//! `owner -> user` or `permission.grantee -> user` references.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, is_stored_superuser, require_superuser_for_target, require_tenant_admin,
    status, strip_if_exists,
};
use super::super::role_checks::{
    ensure_another_active_superuser_in, visible_user_from_catalog, visible_user_in,
};
use super::reassign_owned::plan_reassign_owned_and_sweep_grants;

/// How a dropped user's owned objects were disposed of, for the audit trail.
enum OwnershipDisposition {
    /// Objects were reassigned to the named tenant administrator.
    Reassigned(String),
    /// The user owned nothing that required reassignment.
    NoneOwned,
}

/// DROP USER [IF EXISTS] <name>
pub async fn drop_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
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

    // Fast-path pre-check before acquiring the cluster lease.
    let Some(pre_target) = visible_user_in(state, identity, username) else {
        if if_exists {
            return Ok(status("DROP USER"));
        }
        return Err(DdlError::new(
            "42704",
            format!("user '{username}' does not exist"),
        ));
    };
    if is_own_account(identity, pre_target.user_id, &pre_target.username) {
        return Err(DdlError::new("42501", "cannot drop your own user"));
    }
    require_superuser_for_target(identity, &pre_target, "drop")?;

    let mut deferred_err: Option<DdlError> = None;
    let mut if_exists_noop = false;
    let mut disposition: Option<OwnershipDisposition> = None;

    propose_catalog_batch_async(state, |catalog| {
        let target = visible_user_from_catalog(catalog, username)?
            .filter(|u| identity.is_superuser || u.tenant_id == identity.tenant_id.as_u64());
        let Some(target) = target else {
            if if_exists {
                if_exists_noop = true;
            } else {
                deferred_err = Some(DdlError::new(
                    "42704",
                    format!("user '{username}' does not exist"),
                ));
            }
            return Ok(Vec::new());
        };

        if is_own_account(identity, target.user_id, &target.username) {
            deferred_err = Some(DdlError::new("42501", "cannot drop your own user"));
            return Ok(Vec::new());
        }
        if let Err(err) = require_superuser_for_target(identity, &target, "drop") {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }

        let user_tenant = crate::types::TenantId::new(target.tenant_id);
        let authoritative_admin = catalog.authoritative_tenant_admin(user_tenant.as_u64())?;
        if authoritative_admin.as_deref() == Some(username) {
            deferred_err = Some(DdlError::new(
                "55006",
                format!(
                    "cannot drop user '{username}': it is the authoritative tenant administrator"
                ),
            ));
            return Ok(Vec::new());
        }
        if is_stored_superuser(&target)
            && let Err(err) = ensure_another_active_superuser_in(state, catalog, username, "drop")?
        {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }

        let (mut entries, admin_name) =
            match plan_reassign_owned_and_sweep_grants(catalog, username, user_tenant) {
                Ok(planned) => planned,
                Err(err) => {
                    deferred_err = Some(err);
                    return Ok(Vec::new());
                }
            };
        entries.push(CatalogEntry::DropUser {
            username: username.to_string(),
        });
        disposition = Some(match admin_name {
            Some(admin) => OwnershipDisposition::Reassigned(admin),
            None => OwnershipDisposition::NoneOwned,
        });
        Ok(entries)
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if if_exists_noop {
        return Ok(status("DROP USER"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }
    let Some(disposition) = disposition else {
        return Err(DdlError::internal(
            "DROP USER planned no catalog entry without an error",
        ));
    };

    let detail = match disposition {
        OwnershipDisposition::Reassigned(admin_name) => {
            format!("dropped user '{username}' (ownership reassigned to '{admin_name}')")
        }
        OwnershipDisposition::NoneOwned => {
            format!("dropped user '{username}' (no owned objects required reassignment)")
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

#[cfg(test)]
#[path = "drop_tests.rs"]
mod tests;
