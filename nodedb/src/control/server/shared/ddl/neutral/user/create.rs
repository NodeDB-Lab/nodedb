// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE USER` DDL handler.
//!
//! The tenant-admin gate, IF NOT EXISTS short-circuit, tenant-selector
//! resolution, the password hash, catalog propose, the post-apply role check,
//! and `audit_record` run here. The result is [`DdlResult`] / [`DdlError`].

use std::sync::Arc;

use nodedb_sql::ddl_ast::TenantSelector;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    parse_role, require_superuser_for_role, require_tenant_admin, status,
};

/// Resolve a [`TenantSelector`] to a numeric [`TenantId`] against `catalog`.
fn resolve_tenant_selector_in(
    catalog: &SystemCatalog,
    selector: &TenantSelector,
) -> Result<TenantId, DdlError> {
    match selector {
        TenantSelector::Id(id) => Ok(TenantId::new(*id)),
        TenantSelector::Name(name) => {
            let stored = catalog
                .find_tenant_by_name(name)
                .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
                .ok_or_else(|| DdlError::new("42704", format!("tenant '{name}' not found")))?;
            Ok(TenantId::new(stored.tenant_id))
        }
    }
}

/// CREATE USER [IF NOT EXISTS] <name> WITH PASSWORD '<password>' [ROLE <role>]
/// [TENANT <id> | TENANT '<name>']
pub async fn create_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    username: &str,
    password: &str,
    role_name: Option<&str>,
    tenant: Option<&TenantSelector>,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create users")?;

    if username.is_empty() {
        return Err(DdlError::new(
            "42601",
            "syntax: CREATE USER <name> WITH PASSWORD '<password>' [ROLE <role>] [TENANT <id>]",
        ));
    }

    if password.is_empty() {
        return Err(DdlError::new(
            "42601",
            "password must be a single-quoted string",
        ));
    }

    let role = role_name.map(parse_role).unwrap_or(Role::ReadWrite);
    require_superuser_for_role(identity, &role)?;
    if tenant.is_some() && !identity.is_superuser {
        return Err(DdlError::new("42501", "only superuser can assign tenants"));
    }
    let pre_tenant_id = if let Some(selector) = tenant {
        resolve_tenant_selector_in(state.credentials.catalog(), selector)?
    } else {
        identity.tenant_id
    };

    // The name is taken when the statement sees the user: created earlier
    // in its transaction counts, dropped earlier in it frees the name.
    // `IF NOT EXISTS`: re-creating an existing user in the target tenant is
    // a no-op success; a collision with another tenant is refused with 42710.
    // The plan checks the name again under the DDL preparation lock.
    if super::super::role_checks::visible_user(state, username).is_some() {
        return name_taken(state, username, pre_tenant_id, if_not_exists);
    }

    let tenant_recorded =
        super::super::role_checks::tenant_recorded(state.credentials.catalog(), pre_tenant_id)
            .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?;

    // Build the `StoredUser` locally (hash + salt). Followers cannot
    // reproduce the random salt, so this step MUST happen on the proposer
    // node. Argon2 is CPU-bound: it runs off the async worker and before the
    // DDL preparation lock, so no other DDL waits for it. The plan only
    // allocates the user id.
    let credentials = Arc::clone(&state.credentials);
    let (name, secret, roles) = (
        username.to_string(),
        password.to_string(),
        vec![role.clone()],
    );
    let hashed =
        tokio::task::spawn_blocking(move || credentials.hash_new_user(&name, &secret, roles))
            .await
            .map_err(|e| DdlError::internal(format!("password hashing task failed: {e}")))?
            .map_err(|e| DdlError::new("42710", e.to_string()))?;
    crate::fail_point!("user::create::before_batch");

    let mut deferred_err: Option<DdlError> = None;
    let mut if_not_exists_noop = false;
    let mut planned: Option<(TenantId, u64)> = None;
    let mut observed: Option<CreateGuard> = None;

    // Re-check tenant resolution, username uniqueness, and role validity, then
    // allocate the user id and propose `PutUser` under the serialized DDL
    // preparation lock and cluster lease so concurrent CREATE USER or DROP
    // TENANT requests cannot collide or waste user IDs.
    let batch = propose_catalog_batch_async(state, |catalog| {
        let tenant_id = if let Some(selector) = tenant {
            match resolve_tenant_selector_in(catalog, selector) {
                Ok(tid) => tid,
                Err(err) => {
                    deferred_err = Some(err);
                    return Ok(Vec::new());
                }
            }
        } else {
            identity.tenant_id
        };

        if let Err(err) =
            super::super::role_checks::refuse_dropped_tenant(catalog, tenant_id, tenant_recorded)?
        {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }

        if let Some(existing) =
            super::super::role_checks::visible_user_from_catalog(catalog, username)?
        {
            match taken_by(existing.tenant_id, username, tenant_id, if_not_exists) {
                Ok(_) => if_not_exists_noop = true,
                Err(err) => deferred_err = Some(err),
            }
            return Ok(Vec::new());
        }

        if let Err(err) = super::super::role_checks::check_user_roles_in(
            catalog,
            std::slice::from_ref(&role),
            tenant_id,
        )? {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }

        if ddl_buffer::is_active() {
            match user_guard(username).observe_committed(state) {
                Ok(guard) => observed = Some(guard),
                Err(err) => {
                    deferred_err = Some(err);
                    return Ok(Vec::new());
                }
            }
        }

        let stored = match state.credentials.allocate_new_user(hashed, tenant_id) {
            Ok(stored) => stored,
            Err(err) => {
                deferred_err = Some(DdlError::new("42710", err.to_string()));
                return Ok(Vec::new());
            }
        };
        planned = Some((tenant_id, stored.user_id));
        Ok(vec![CatalogEntry::PutUser(Box::new(stored))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if if_not_exists_noop {
        return Ok(status("CREATE USER"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }
    let Some((tenant_id, user_id)) = planned else {
        return Err(DdlError::internal(
            "CREATE USER planned no catalog entry without an error",
        ));
    };

    if matches!(batch.outcome, BatchOutcome::Replicated { .. }) {
        // The batch returns once the entry applied on THIS node, and the
        // synchronous post_apply (`install_replicated_user`) runs before the
        // applied-index watermark bumps. So a committed entry is visible now.
        // A record with another user id means a racing CREATE USER won the
        // name. A missing user means the applier skipped the entry because
        // its role was dropped first, or the entry was truncated by a leader
        // change (`propose` returns the assigned index before the quorum
        // ack). The first two are refused by name; the last is retryable, and
        // `exec_ddl_on_any_leader` re-proposes against whoever leads now.
        let persisted = state
            .credentials
            .catalog()
            .get_user(username)
            .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?;
        if let Some(existing) = persisted
            && existing.user_id != user_id
        {
            return taken_by(existing.tenant_id, username, tenant_id, if_not_exists);
        }
        super::super::role_checks::confirm_user_roles(
            state,
            username,
            std::slice::from_ref(&role),
            tenant_id,
        )?;
    }
    // A `Buffered` outcome falls through: the open transaction owns the entry
    // until COMMIT, so neither the cache install nor the truncation check
    // applies — the user does not exist yet and must not. COMMIT runs the
    // guard again, so a user another session committed meanwhile refuses it.
    if let (BatchOutcome::Buffered, Some(observed)) = (&batch.outcome, observed) {
        ddl_buffer::attach_create_guard(1, observed);
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(tenant_id),
        &identity.username,
        &format!("created user '{username}' in tenant {tenant_id}"),
    );

    Ok(status("CREATE USER"))
}

/// The name check COMMIT repeats for a buffered `CREATE USER`.
fn user_guard(username: &str) -> CreateGuard {
    let username = username.to_string();
    CreateGuard::new("user", username.clone(), move |state| {
        Ok(super::super::role_checks::visible_user(state, &username).is_some())
    })
}

/// The result of a CREATE USER whose name is taken: a no-op success under
/// `IF NOT EXISTS` when the holder is in the target tenant, else 42710.
fn name_taken(
    state: &SharedState,
    username: &str,
    tenant_id: TenantId,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    match super::super::role_checks::visible_user(state, username) {
        Some(existing) => taken_by(existing.tenant_id, username, tenant_id, if_not_exists),
        None => Err(already_exists(username)),
    }
}

/// [`name_taken`] for a holder of tenant `holder_tenant`.
fn taken_by(
    holder_tenant: u64,
    username: &str,
    tenant_id: TenantId,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    if if_not_exists && holder_tenant == tenant_id.as_u64() {
        return Ok(status("CREATE USER"));
    }
    Err(already_exists(username))
}

fn already_exists(username: &str) -> DdlError {
    DdlError::new("42710", format!("user '{username}' already exists"))
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
