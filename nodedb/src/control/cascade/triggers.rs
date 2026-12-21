// SPDX-License-Identifier: BUSL-1.1

//! Trigger enumeration for `PurgeCollection` cascade.
//!
//! A trigger fires on DML against a specific collection. When that
//! collection is hard-deleted, every trigger bound to it must be
//! dropped in the same metadata-raft commit — leaving a trigger that
//! references a missing collection would make every subsequent write
//! path evaluate the orphan at trigger-dispatch time.

use crate::control::security::catalog::SystemCatalog;

/// Enumerate triggers bound to `(database_id, tenant_id, collection)`.
/// Returns trigger names only.
pub fn find_triggers_on(
    catalog: &SystemCatalog,
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    let all = catalog.load_triggers_in_database(database_id, tenant_id)?;
    let mut out: Vec<String> = all
        .into_iter()
        .filter(|t| t.collection == collection)
        .map(|t| t.name)
        .collect();
    out.sort();
    Ok(out)
}

#[cfg(test)]
#[path = "triggers_tests.rs"]
mod tests;
