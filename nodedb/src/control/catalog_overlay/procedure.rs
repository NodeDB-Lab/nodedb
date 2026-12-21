// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for stored procedures.
//!
//! See [`super::collection`] for the mechanism this mirrors.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::procedure_types::StoredProcedure;

/// True when `entry` mutates the procedure `(database_id, tenant_id, name)`.
fn targets(entry: &CatalogEntry, database_id: DatabaseId, tenant_id: u64, name: &str) -> bool {
    match entry {
        CatalogEntry::PutProcedure(stored) => {
            stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == name
        }
        CatalogEntry::DeleteProcedure {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        } => *entry_db == database_id && *entry_tenant == tenant_id && entry_name == name,
        _ => false,
    }
}

/// Replay one buffered entry over the state resolved so far.
fn step(current: Option<StoredProcedure>, entry: &CatalogEntry) -> Option<StoredProcedure> {
    match entry {
        CatalogEntry::PutProcedure(stored) => Some((**stored).clone()),
        CatalogEntry::DeleteProcedure { .. } => None,
        _ => current,
    }
}

/// Resolve one procedure through this connection's uncommitted DDL.
pub fn resolve_procedure(
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    committed: Option<StoredProcedure>,
) -> Option<StoredProcedure> {
    super::core::resolve(
        committed,
        |entry| targets(entry, database_id, tenant_id, name),
        step,
    )
}

#[cfg(test)]
#[path = "procedure_tests.rs"]
mod tests;
