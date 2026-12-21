// SPDX-License-Identifier: BUSL-1.1

//! Apply resource-quota catalog entries to `SystemCatalog` redb.
//!
//! Every function writes the raw record consensus already accepted. Record
//! validation and ceiling checks belong to the leader, before the propose.

use nodedb_types::{DatabaseId, QuotaRecord, TenantId};

use crate::control::security::catalog::{SystemCatalog, catalog_err};
use crate::diag::{DATABASE_SCOPE, TENANT_SCOPE};

/// Apply a `PutDatabaseQuota` entry.
pub fn put_database(
    db_id: u64,
    record: &QuotaRecord,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .write_database_quota(DatabaseId::new(db_id), record)
        .map_err(|e| {
            crate::diag::quota_row_write_failed(&e, "write_database_quota", db_id, None);
            catalog_err(&format!("write_database_quota (database {db_id})"), e)
        })
}

/// Apply a `DeleteDatabaseQuota` entry.
pub fn delete_database(db_id: u64, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .delete_database_quota(DatabaseId::new(db_id))
        .map_err(|e| {
            crate::diag::quota_row_write_failed(&e, "delete_database_quota", db_id, None);
            catalog_err(&format!("delete_database_quota (database {db_id})"), e)
        })
}

/// Apply a `PutTenantQuota` entry.
pub fn put_tenant(
    db_id: u64,
    tenant_id: u64,
    record: &QuotaRecord,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .write_tenant_quota(DatabaseId::new(db_id), TenantId::new(tenant_id), record)
        .map_err(|e| {
            crate::diag::quota_row_write_failed(&e, "write_tenant_quota", db_id, Some(tenant_id));
            catalog_err(
                &format!("write_tenant_quota (database {db_id}, tenant {tenant_id})"),
                e,
            )
        })
}

/// Apply a `DeleteTenantQuota` entry.
pub fn delete_tenant(db_id: u64, tenant_id: u64, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .delete_tenant_quota(DatabaseId::new(db_id), TenantId::new(tenant_id))
        .map_err(|e| {
            crate::diag::quota_row_write_failed(&e, "delete_tenant_quota", db_id, Some(tenant_id));
            catalog_err(
                &format!("delete_tenant_quota (database {db_id}, tenant {tenant_id})"),
                e,
            )
        })
}

/// Delete the quota rows of a dropped database, its tenant rows included.
pub fn purge_database_scope(db_id: u64, catalog: &SystemCatalog) -> crate::Result<()> {
    let rows = catalog
        .list_tenant_quotas_for_database(DatabaseId::new(db_id))
        .map_err(|e| {
            crate::diag::quota_scope_purge_incomplete(&e, DATABASE_SCOPE, Some(db_id), None);
            catalog_err(&format!("tenant quota scan (database {db_id})"), e)
        })?;
    for (tenant_id, _) in rows {
        delete_tenant(db_id, tenant_id.as_u64(), catalog)?;
    }
    delete_database(db_id, catalog)
}

/// Delete a dropped tenant's quota rows in every database.
pub fn purge_tenant_scope(tenant_id: u64, catalog: &SystemCatalog) -> crate::Result<()> {
    let rows = catalog.list_all_tenant_quotas().map_err(|e| {
        crate::diag::quota_scope_purge_incomplete(&e, TENANT_SCOPE, None, Some(tenant_id));
        catalog_err(&format!("tenant quota scan (tenant {tenant_id})"), e)
    })?;
    for (db_id, row_tenant, _) in rows {
        if row_tenant.as_u64() == tenant_id {
            delete_tenant(db_id.as_u64(), tenant_id, catalog)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "quota_tests.rs"]
mod tests;
