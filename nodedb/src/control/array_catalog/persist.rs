// SPDX-License-Identifier: BUSL-1.1

//! Persistence glue for the array catalog.
//!
//! Mirrors the `trigger` / `sequence` registry pattern: the
//! [`SystemCatalog`] owns the redb table and exposes typed read/write
//! helpers (see `control/security/catalog/arrays.rs`). This module
//! provides the bulk `load_all` entry and the `persist` / `remove`
//! wrappers the `PutArray` / `DeleteArray` apply writes through.

use nodedb_types::NodeDbError;

use crate::control::security::catalog::types::SystemCatalog;

use super::entry::ArrayCatalogEntry;
use super::registry::ArrayCatalog;

/// Load every persisted array entry into an in-memory registry.
/// Called once at server startup.
pub fn load_all(catalog: &SystemCatalog) -> Result<ArrayCatalog, NodeDbError> {
    let mut reg = ArrayCatalog::new();
    let entries = catalog.load_all_arrays().map_err(NodeDbError::from)?;
    for entry in entries {
        reg.register(entry)?;
    }
    Ok(reg)
}

/// Register every entry of a boot-time `load_all_arrays` read into `reg`.
///
/// `Err` when the read failed or an entry does not register: an array the
/// catalog declares and the registry lacks reads as absent. An id already
/// present is skipped, so a second load never duplicates an entry.
pub fn register_loaded(
    reg: &mut ArrayCatalog,
    loaded: crate::Result<Vec<ArrayCatalogEntry>>,
) -> crate::Result<()> {
    for entry in loaded? {
        if reg.lookup_by_id(&entry.array_id).is_some() {
            continue;
        }
        reg.register(entry).map_err(|e| crate::Error::Storage {
            engine: "array".into(),
            detail: format!("array catalog entry did not register: {e}"),
        })?;
    }
    Ok(())
}

/// Persist (or overwrite) a single entry.
pub fn persist(catalog: &SystemCatalog, entry: &ArrayCatalogEntry) -> Result<(), NodeDbError> {
    catalog.put_array(entry).map_err(NodeDbError::from)
}

/// Remove by explicit array identity.
pub fn remove(
    catalog: &SystemCatalog,
    array_id: &nodedb_array::types::ArrayId,
) -> Result<(), NodeDbError> {
    catalog
        .delete_array_in_database(array_id.tenant_id, array_id.database_id, &array_id.name)
        .map(|_existed| ())
        .map_err(NodeDbError::from)
}

/// Remove the array under `array_id` and move every surrogate mapping to
/// `to`, in one durable transaction.
pub fn move_with_surrogates(
    catalog: &SystemCatalog,
    array_id: &nodedb_array::types::ArrayId,
    to: nodedb_types::DatabaseId,
) -> Result<(), NodeDbError> {
    catalog
        .move_array_surrogates_in_database(
            array_id.tenant_id,
            array_id.database_id,
            to,
            &array_id.name,
        )
        .map(|_existed| ())
        .map_err(NodeDbError::from)
}

/// Remove an array and every surrogate mapping in one durable transaction.
pub fn remove_with_surrogates(
    catalog: &SystemCatalog,
    array_id: &nodedb_array::types::ArrayId,
) -> Result<(), NodeDbError> {
    catalog
        .delete_array_and_surrogates_in_database(
            array_id.tenant_id,
            array_id.database_id,
            &array_id.name,
        )
        .map(|_existed| ())
        .map_err(NodeDbError::from)
}

#[cfg(test)]
#[path = "persist_tests.rs"]
mod tests;
