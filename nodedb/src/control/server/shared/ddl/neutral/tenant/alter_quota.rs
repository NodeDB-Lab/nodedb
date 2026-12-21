// SPDX-License-Identifier: BUSL-1.1

//! Handler for `ALTER TENANT <name> IN DATABASE <db> SET QUOTA (...)`.
//!
//! Loads the tenant's stored `QuotaRecord` (or `QuotaRecord::DEFAULT`), merges
//! the partial spec, validates the result, and replicates it to
//! `_system.tenant_quotas` through the metadata raft group. Post-apply pushes
//! the record into live enforcement on every node: the admission registry's
//! tenant connection cap and the memory governor's tenant byte ceiling.

use nodedb_sql::ddl_ast::AlterTenantOperation;
use nodedb_types::QuotaRecord;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::replicate::propose_and_apply_async;
use super::support::{authorize_and_resolve_tenant_in_database, status};

/// Handle `ALTER TENANT <name> IN DATABASE <db> SET QUOTA (...)`.
pub async fn handle_alter_tenant_quota(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    database: &str,
    operation: &AlterTenantOperation,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, tenant_id) = authorize_and_resolve_tenant_in_database(
        state,
        identity,
        name,
        database,
        "alter tenant quota",
    )?;

    let catalog = state.credentials.catalog();
    let AlterTenantOperation::SetQuota(spec) = operation;

    // Load existing record (or DEFAULT) and keep a verbatim copy so the audit
    // entry records the exact before/after; the catalog layer enforces the
    // sum-of-tenant-quotas ≤ database-quota invariant on `check_tenant_quota`.
    let before = catalog
        .get_tenant_quota(db_id, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("quota read failed", &e))?
        .unwrap_or(QuotaRecord::DEFAULT);
    let mut record = before.clone();
    record.merge(spec);

    catalog
        .check_tenant_quota(db_id, tenant_id, &record)
        .map_err(|e| DdlError::from_error(&e))?;

    // Replicated: every node writes the row and installs the quota in its live
    // enforcement components via post-apply.
    propose_and_apply_async(
        state,
        &CatalogEntry::PutTenantQuota {
            db_id: db_id.as_u64(),
            tenant_id: tenant_id.as_u64(),
            record: Box::new(record.clone()),
        },
    )
    .await?;

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!(
            "ALTER TENANT {name} IN DATABASE {database} SET QUOTA — before: [{}] — after: [{}]",
            before.audit_summary(),
            record.audit_summary()
        ),
    );

    Ok(status("ALTER TENANT"))
}

#[cfg(test)]
#[path = "alter_quota_tests.rs"]
mod tests;
