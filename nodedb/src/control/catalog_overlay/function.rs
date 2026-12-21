// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for user-defined functions.
//!
//! See [`super::collection`] for the mechanism this mirrors.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::function_types::StoredFunction;

/// True when `entry` mutates the function `(database_id, tenant_id, name)`.
fn targets(entry: &CatalogEntry, database_id: DatabaseId, tenant_id: u64, name: &str) -> bool {
    match entry {
        CatalogEntry::PutFunction(stored) => {
            stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == name
        }
        CatalogEntry::DeleteFunction {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        } => *entry_db == database_id && *entry_tenant == tenant_id && entry_name == name,
        _ => false,
    }
}

/// Replay one buffered entry over the state resolved so far.
fn step(current: Option<StoredFunction>, entry: &CatalogEntry) -> Option<StoredFunction> {
    match entry {
        CatalogEntry::PutFunction(stored) => Some((**stored).clone()),
        CatalogEntry::DeleteFunction { .. } => None,
        _ => current,
    }
}

/// Resolve one function through this connection's uncommitted DDL.
pub fn resolve_function(
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    committed: Option<StoredFunction>,
) -> Option<StoredFunction> {
    super::core::resolve(
        committed,
        |entry| targets(entry, database_id, tenant_id, name),
        step,
    )
}

#[cfg(test)]
#[path = "function_tests.rs"]
mod tests;
