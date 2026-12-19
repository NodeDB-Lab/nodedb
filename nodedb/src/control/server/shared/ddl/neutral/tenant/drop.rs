// SPDX-License-Identifier: BUSL-1.1

//! `DROP TENANT [IF EXISTS] <id|name>` handler.
//!
//! Accepts either a numeric tenant id or a tenant name (single-quoted
//! optional), parallel to the `CREATE TENANT <name>` and
//! `SHOW TENANT <name|id>` paths.
//!
//! The `drop_lifecycle_admin` cleanup calls `neutral::user::drop_user`
//! directly, because that function is protocol-neutral.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::strip_if_exists;
use super::support::{ddl_err, resolve_tenant_ref, status, tenant_exists};

pub async fn drop_tenant(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(ddl_err(
            "42501",
            "permission denied: only superuser can drop tenants",
        ));
    }
    // Tenant teardown currently coordinates catalog rows with several
    // in-memory security stores. It must not enter the generic transactional
    // DDL buffer, whose rollback only discards metadata entries and cannot undo
    // those side effects.
    if crate::control::server::shared::session::ddl_buffer::is_active() {
        return Err(ddl_err(
            "0A000",
            "DROP TENANT is not allowed inside an explicit transaction",
        ));
    }

    let (if_exists, parts) = strip_if_exists(parts, 2);

    if parts.len() < 3 {
        return Err(ddl_err(
            "42601",
            "syntax: DROP TENANT [IF EXISTS] <id|name>",
        ));
    }

    // Accept either a numeric id or a tenant name; mirror the existing
    // CREATE TENANT name-resolution path. A name that matches no tenant yields
    // `None` here; an unknown numeric id resolves to a candidate that the
    // existence gate below rejects, so both forms behave identically.
    let tenant_id = match resolve_tenant_ref(state, parts[2])? {
        Some(tid) => tid,
        None => {
            // Name token did not resolve to any tenant.
            if if_exists {
                return Ok(status("DROP TENANT"));
            }
            return Err(ddl_err(
                "42704",
                format!("tenant '{}' does not exist", parts[2]),
            ));
        }
    };
    let tid = tenant_id.as_u64();

    if tid == 0 {
        return Err(ddl_err("42501", "cannot drop system tenant (0)"));
    }

    // Existence gate, uniform across numeric ids and resolved names: an unknown
    // tenant is a no-op under `IF EXISTS`, otherwise `42704` — never a silent
    // delete proposal for a tenant that does not exist.
    if !tenant_exists(state, tenant_id)? {
        if if_exists {
            return Ok(status("DROP TENANT"));
        }
        return Err(ddl_err(
            "42704",
            format!("tenant '{}' does not exist", parts[2]),
        ));
    }

    // A drop the reconcile refuses must keep its approval, so the refusal runs
    // before the gate consumes one.
    let lifecycle_admin = tenant_blockers(state, tenant_id)?;

    let op_key = format!("DROP TENANT {tid}");
    let gate =
        super::super::emergency_ddl::two_party_gate(state, identity, "DROP TENANT", &op_key)?;

    // Reconcile the tenant's users before removing the tenant row.
    //
    // `SHOW TENANTS` derives its row set from the union of catalog
    // tenants and every user's `tenant_id`, so any user left pointing
    // at this tenant resurrects it as a ghost row (retained id, empty
    // name) after the catalog row is gone. To keep `DROP TENANT`
    // consistent with `DROP USER` (hard-delete, disappears from
    // `SHOW`), the tenant's users must be reconciled here:
    //
    //   * the lifecycle-owned `<name>_admin` auto-provisioned by
    //     `CREATE TENANT` is dropped as part of the tenant lifecycle;
    //   * any other user is real and operator-owned — refuse the drop
    //     (`42501`) and name them, so nobody is silently hard-deleted.
    if let Some(admin) = lifecycle_admin {
        drop_lifecycle_admin(state, identity, &admin).await?;
    }

    let entry = CatalogEntry::DeleteTenant { tenant_id: tid };
    propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        AuditEvent::TenantDeleted,
        Some(tenant_id),
        &identity.username,
        &format!(
            "dropped tenant {tenant_id} (approved by {})",
            gate.approvers(identity)
        ),
    );

    Ok(status("DROP TENANT"))
}

/// Check the users that belong to `tenant_id` before its catalog row is
/// removed, so the tenant cannot survive as a ghost in `SHOW TENANTS` (which
/// unions catalog tenants with every user's `tenant_id`).
///
/// Any user other than the lifecycle-owned administrator persisted by
/// `CREATE TENANT` is operator-owned. The drop is refused with `42501` and
/// those users are named, so no real account is silently hard-deleted.
/// Returns the lifecycle administrator, which the drop removes.
fn tenant_blockers(state: &SharedState, tenant_id: TenantId) -> Result<Option<String>, DdlError> {
    let Some(admin_username) = state
        .credentials
        .catalog()
        .authoritative_tenant_admin(tenant_id.as_u64())
        .map_err(|error| DdlError::from_error_in_context("load tenant administrator", &error))?
    else {
        return Ok(None);
    };

    // The same active-user set `SHOW TENANTS` unions over: checking exactly
    // this set is what clears the ghost.
    let members: Vec<String> = state
        .credentials
        .list_user_details()
        .into_iter()
        .filter(|u| u.tenant_id == tenant_id)
        .map(|u| u.username)
        .collect();

    let mut lifecycle_admin = None;
    let mut others = Vec::new();
    for username in members {
        if username == admin_username {
            lifecycle_admin = Some(username);
        } else {
            others.push(username);
        }
    }

    if !others.is_empty() {
        others.sort();
        return Err(ddl_err(
            "42501",
            format!(
                "cannot drop tenant: {} user(s) still belong to it; drop or \
                 reassign them first: {}",
                others.len(),
                others.join(", ")
            ),
        ));
    }
    Ok(lifecycle_admin)
}

/// Hard-delete the lifecycle-owned administrator through the canonical
/// `DROP USER` handler, so ownership reassignment, session invalidation, and
/// catalog and redb removal all run.
async fn drop_lifecycle_admin(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    admin: &str,
) -> Result<(), DdlError> {
    let parts = ["DROP", "USER", admin];
    super::super::user::drop_tenant_admin(state, identity, &parts)
        .await
        .map(|_| ())
}
