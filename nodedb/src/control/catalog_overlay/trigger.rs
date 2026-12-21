// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for triggers.
//!
//! See [`super::collection`] for the mechanism this mirrors.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::trigger_types::StoredTrigger;

/// True when `entry` mutates the trigger `(database_id, tenant_id, name)`.
fn targets(entry: &CatalogEntry, database_id: DatabaseId, tenant_id: u64, name: &str) -> bool {
    match entry {
        CatalogEntry::PutTrigger(stored) => {
            stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == name
        }
        CatalogEntry::DeleteTrigger {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        } => *entry_db == database_id && *entry_tenant == tenant_id && entry_name == name,
        _ => false,
    }
}

/// Replay one buffered entry over the state resolved so far.
fn step(current: Option<StoredTrigger>, entry: &CatalogEntry) -> Option<StoredTrigger> {
    match entry {
        CatalogEntry::PutTrigger(stored) => Some((**stored).clone()),
        CatalogEntry::DeleteTrigger { .. } => None,
        _ => current,
    }
}

/// Resolve one trigger through this connection's uncommitted DDL.
pub fn resolve_trigger(
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    committed: Option<StoredTrigger>,
) -> Option<StoredTrigger> {
    super::core::resolve(
        committed,
        |entry| targets(entry, database_id, tenant_id, name),
        step,
    )
}

#[cfg(test)]
#[path = "trigger_tests.rs"]
mod tests;
