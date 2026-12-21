// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for materialized views.
//!
//! See [`super::collection`] for the mechanism this mirrors. The target
//! identity is `(database_id, tenant_id, name)`, matching the catalog key.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::types::StoredMaterializedView;

/// True when `entry` mutates the materialized view
/// `(database_id, tenant_id, name)`.
fn targets(entry: &CatalogEntry, database_id: u64, tenant_id: u64, name: &str) -> bool {
    match entry {
        CatalogEntry::PutMaterializedView(stored) => {
            stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == name
        }
        CatalogEntry::DeleteMaterializedView {
            database_id: entry_database,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        } => *entry_database == database_id && *entry_tenant == tenant_id && entry_name == name,
        _ => false,
    }
}

/// Replay one buffered entry over the state resolved so far.
fn step(
    current: Option<StoredMaterializedView>,
    entry: &CatalogEntry,
) -> Option<StoredMaterializedView> {
    match entry {
        CatalogEntry::PutMaterializedView(stored) => Some((**stored).clone()),
        CatalogEntry::DeleteMaterializedView { .. } => None,
        _ => current,
    }
}

/// Resolve one materialized view through this connection's uncommitted DDL.
pub fn resolve_materialized_view(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    committed: Option<StoredMaterializedView>,
) -> Option<StoredMaterializedView> {
    super::core::resolve(
        committed,
        |entry| targets(entry, database_id, tenant_id, name),
        step,
    )
}

#[cfg(test)]
#[path = "materialized_view_tests.rs"]
mod tests;
