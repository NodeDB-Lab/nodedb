// SPDX-License-Identifier: BUSL-1.1

//! The alert rules and retention policies on a collection.
//!
//! Each names its collection by name and runs in the background as its owner.
//! Left behind by a drop, a retention policy would expire rows of the next
//! collection of that name, and an alert would evaluate them. So both block
//! the drop. The DDL the statement's own block buffered counts.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::{RowChange, resolve_rows};
use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

/// Names of the alert rules on `collection`.
pub fn find_alerts_on(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    let database = database_id.as_u64();
    let alerts = resolve_rows(
        catalog.load_all_alert_rules()?,
        |row| (row.database_id, row.tenant_id, row.name.clone()),
        |entry| match entry {
            CatalogEntry::PutAlertRule(row) => Some(RowChange::Put((**row).clone())),
            CatalogEntry::DeleteAlertRule {
                database_id,
                tenant_id,
                name,
            } => Some(RowChange::Delete((*database_id, *tenant_id, name.clone()))),
            _ => None,
        },
    );
    Ok(alerts
        .into_iter()
        .filter(|row| {
            row.database_id == database
                && row.tenant_id == tenant_id
                && row.collection == collection
        })
        .map(|row| row.name)
        .collect())
}

/// Names of the retention policies on `collection`.
pub fn find_retention_policies_on(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    let database = database_id.as_u64();
    let policies = resolve_rows(
        catalog.load_all_retention_policies()?,
        |row| (row.database_id, row.tenant_id, row.name.clone()),
        |entry| match entry {
            CatalogEntry::PutRetentionPolicy(row) => Some(RowChange::Put((**row).clone())),
            CatalogEntry::DeleteRetentionPolicy {
                database_id,
                tenant_id,
                name,
                ..
            } => Some(RowChange::Delete((*database_id, *tenant_id, name.clone()))),
            _ => None,
        },
    );
    Ok(policies
        .into_iter()
        .filter(|row| {
            row.database_id == database
                && row.tenant_id == tenant_id
                && row.collection == collection
        })
        .map(|row| row.name)
        .collect())
}
