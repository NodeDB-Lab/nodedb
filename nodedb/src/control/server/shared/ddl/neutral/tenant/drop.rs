// SPDX-License-Identifier: BUSL-1.1

//! `DROP TENANT [IF EXISTS] <id|name>` handler.
//!
//! Accepts either a numeric tenant id or a tenant name (single-quoted
//! optional), parallel to `CREATE TENANT <name>` and `SHOW TENANT <name|id>`.
//!
//! Resolution, blocker checks, lifecycle-admin owned-object teardown,
//! `DropUser`, and `DeleteTenant` are planned and committed in one
//! `propose_catalog_batch_async` batch under the DDL preparation lock and
//! cluster lease so concurrent user creation or a partial teardown cannot
//! leave ghost tenants or admin-less tenants. The two-party check runs in
//! the same plan, after every refusal the plan makes. The approval is spent
//! only after the batch commits, so a refusal at propose keeps it.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{is_own_account, is_stored_superuser, strip_if_exists};
use super::super::emergency_ddl::{TwoPartyGate, two_party_check};
use super::super::role_checks::ensure_another_active_superuser_in;
use super::super::user::plan_owned_purge_for_tenant_teardown;
use super::support::{ddl_err, resolve_tenant_ref_in, status, tenant_exists_in};

/// Audit payload captured during batch planning for `DROP TENANT`.
struct PlannedTenantDrop {
    tenant_id: TenantId,
    dropped_admin: Option<(String, usize)>,
    /// The two-party gate the drop cleared. [`drop_tenant`] spends its
    /// approval after the batch commits.
    gate: TwoPartyGate,
}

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
    // Tenant teardown coordinates catalog rows with several in-memory security
    // stores. It must not enter the transactional DDL buffer, whose rollback
    // only discards metadata entries and cannot undo those side effects.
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

    let token = parts[2];
    if token.parse::<u64>() == Ok(0) {
        return Err(ddl_err("42501", "cannot drop system tenant (0)"));
    }
    if token.parse::<u64>().is_err() && token.trim_matches('\'').is_empty() {
        return Err(ddl_err(
            "42601",
            "TENANT reference must be a numeric id or a tenant name",
        ));
    }

    let mut deferred_err: Option<DdlError> = None;
    let mut if_exists_noop = false;
    let mut planned: Option<PlannedTenantDrop> = None;

    propose_catalog_batch_async(state, |catalog| {
        match plan_tenant_drop(state, catalog, identity, token, if_exists)? {
            TenantDropPlan::Noop => {
                if_exists_noop = true;
                Ok(Vec::new())
            }
            TenantDropPlan::Refused(err) => {
                deferred_err = Some(err);
                Ok(Vec::new())
            }
            TenantDropPlan::Commit { entries, audit } => {
                planned = Some(audit);
                Ok(entries)
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if if_exists_noop {
        return Ok(status("DROP TENANT"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }
    let Some(audit) = planned else {
        return Err(DdlError::internal(
            "DROP TENANT planned no catalog entry without an error",
        ));
    };
    // The batch committed. A refused batch returned at the propose above
    // and kept its approval.
    audit.gate.spend(state);

    if let Some((admin_name, purged)) = audit.dropped_admin {
        state.audit_record(
            AuditEvent::PrivilegeChange,
            Some(identity.tenant_id),
            &identity.username,
            &format!(
                "dropped user '{admin_name}' (tenant teardown purged {purged} owned object(s))"
            ),
        );
    }
    state.audit_record(
        AuditEvent::TenantDeleted,
        Some(audit.tenant_id),
        &identity.username,
        &format!(
            "dropped tenant {} (approved by {})",
            audit.tenant_id,
            audit.gate.approvers(identity)
        ),
    );

    Ok(status("DROP TENANT"))
}

enum TenantDropPlan {
    Noop,
    Refused(DdlError),
    Commit {
        entries: Vec<CatalogEntry>,
        audit: PlannedTenantDrop,
    },
}

/// Resolve the tenant, verify no non-admin users remain, clear the two-party
/// gate, and build the atomic teardown batch (owned-object deletes + grant
/// sweeps + `DropUser` + `DeleteTenant`) against the authoritative `catalog`
/// under the DDL lease.
///
/// `SHOW TENANTS` derives its row set from the union of catalog tenants and
/// every user's `tenant_id`, so a user left pointing at the tenant resurrects
/// it as a ghost row after the catalog row is gone. The lifecycle-owned
/// `<name>_admin` that `CREATE TENANT` provisioned is dropped in the batch.
/// Any other user is operator-owned: the drop is refused with `42501` and
/// those users are named, so no real account is silently hard-deleted.
///
/// A drop a refusal stops keeps its approval. The plan's refusals run before
/// the check, and the check spends nothing: the caller spends the approval
/// after the batch commits. The gate is keyed by the resolved tenant id, so a
/// name and a numeric id approve the same drop.
fn plan_tenant_drop(
    state: &SharedState,
    catalog: &SystemCatalog,
    identity: &AuthenticatedIdentity,
    token: &str,
    if_exists: bool,
) -> crate::Result<TenantDropPlan> {
    let tenant_id = match resolve_tenant_ref_in(catalog, token) {
        Ok(Some(tid)) => tid,
        Ok(None) => {
            return Ok(if if_exists {
                TenantDropPlan::Noop
            } else {
                TenantDropPlan::Refused(ddl_err(
                    "42704",
                    format!("tenant '{token}' does not exist"),
                ))
            });
        }
        Err(err) => return Ok(TenantDropPlan::Refused(err)),
    };
    let tid = tenant_id.as_u64();
    if tid == 0 {
        return Ok(TenantDropPlan::Refused(ddl_err(
            "42501",
            "cannot drop system tenant (0)",
        )));
    }
    match tenant_exists_in(catalog, tenant_id) {
        Ok(true) => {}
        Ok(false) => {
            return Ok(if if_exists {
                TenantDropPlan::Noop
            } else {
                TenantDropPlan::Refused(ddl_err(
                    "42704",
                    format!("tenant '{token}' does not exist"),
                ))
            });
        }
        Err(err) => return Ok(TenantDropPlan::Refused(err)),
    }

    let admin_username = match catalog.authoritative_tenant_admin(tid) {
        Ok(admin) => admin,
        Err(err) => {
            return Ok(TenantDropPlan::Refused(DdlError::from_error_in_context(
                "load tenant administrator",
                &err,
            )));
        }
    };

    let active_members: Vec<_> = catalog
        .load_all_users()?
        .into_iter()
        .filter(|u| u.is_active && u.tenant_id == tid)
        .collect();

    let mut lifecycle_admin = None;
    let mut others = Vec::new();
    for user in active_members {
        if admin_username.as_deref() == Some(user.username.as_str()) {
            lifecycle_admin = Some(user);
        } else {
            others.push(user.username);
        }
    }

    if !others.is_empty() {
        others.sort();
        return Ok(TenantDropPlan::Refused(ddl_err(
            "42501",
            format!(
                "cannot drop tenant: {} user(s) still belong to it; drop or \
                 reassign them first: {}",
                others.len(),
                others.join(", ")
            ),
        )));
    }

    let mut entries = Vec::new();
    let mut dropped_admin = None;
    if let Some(admin) = lifecycle_admin {
        if (!matches!(identity.auth_method, AuthMethod::OidcBearer)
            && admin.username == identity.username)
            || is_own_account(identity, admin.user_id, &admin.username)
        {
            return Ok(TenantDropPlan::Refused(ddl_err(
                "42501",
                "cannot drop your own user",
            )));
        }
        if is_stored_superuser(&admin)
            && let Err(err) =
                ensure_another_active_superuser_in(state, catalog, &admin.username, "drop")?
        {
            return Ok(TenantDropPlan::Refused(err));
        }
        let (teardown_entries, purged) =
            match plan_owned_purge_for_tenant_teardown(catalog, &admin.username, tenant_id) {
                Ok(planned) => planned,
                Err(err) => return Ok(TenantDropPlan::Refused(err)),
            };
        entries.extend(teardown_entries);
        entries.push(CatalogEntry::DropUser {
            username: admin.username.clone(),
        });
        dropped_admin = Some((admin.username, purged));
    }

    let op_key = format!("DROP TENANT {tid}");
    let gate = match two_party_check(state, identity, "DROP TENANT", &op_key) {
        Ok(gate) => gate,
        Err(err) => return Ok(TenantDropPlan::Refused(err)),
    };

    entries.push(CatalogEntry::DeleteTenant { tenant_id: tid });
    Ok(TenantDropPlan::Commit {
        entries,
        audit: PlannedTenantDrop {
            tenant_id,
            dropped_admin,
            gate,
        },
    })
}

#[cfg(test)]
#[path = "drop_tests.rs"]
mod tests;
