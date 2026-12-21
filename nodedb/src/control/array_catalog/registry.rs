// SPDX-License-Identifier: BUSL-1.1

//! In-memory registry of all arrays, mirrored to the system catalog.
//!
//! The registry is keyed by the full [`ArrayId`].  A name is only unique
//! within its tenant/database scope, so a bare name never addresses catalog
//! state. All public methods return
//! cloned [`ArrayCatalogEntry`] values — the handle is an `Arc<RwLock>`
//! shared between Control and the Data Plane, and callers must not
//! hold the internal lock across engine calls.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use nodedb_array::types::ArrayId;
use nodedb_types::NodeDbError;

use super::entry::ArrayCatalogEntry;

/// Shared-ownership handle. `RwLock` (not `Mutex`) because the Data
/// Plane does read-mostly lookups during scans while DDL is rare.
pub type ArrayCatalogHandle = Arc<RwLock<ArrayCatalog>>;

/// Purely in-memory index; persistence is the caller's concern (see
/// [`super::persist`]).
#[derive(Debug, Default)]
pub struct ArrayCatalog {
    entries: HashMap<ArrayId, ArrayCatalogEntry>,
}

impl ArrayCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn handle() -> ArrayCatalogHandle {
        Arc::new(RwLock::new(Self::new()))
    }

    /// Insert a new entry. Duplicate name or id is rejected — DDL must
    /// drop the existing array first.
    pub fn register(&mut self, entry: ArrayCatalogEntry) -> Result<(), NodeDbError> {
        if self.entries.contains_key(&entry.array_id) {
            return Err(NodeDbError::array(
                entry.name.clone(),
                "array id already registered",
            ));
        }
        self.entries.insert(entry.array_id.clone(), entry);
        Ok(())
    }

    /// Look up a name in its explicit tenant/database namespace.
    pub fn lookup_by_name_in_database(
        &self,
        tenant_id: nodedb_types::TenantId,
        database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Option<ArrayCatalogEntry> {
        self.lookup_by_id(&ArrayId::in_database(tenant_id, database_id, name))
    }

    /// The DEFAULT-database array named `name`, under any tenant. Test
    /// harnesses use it. A production path addresses an array by its
    /// [`ArrayId`].
    pub fn lookup_by_name(&self, name: &str) -> Option<ArrayCatalogEntry> {
        self.entries
            .iter()
            .find(|(id, _)| id.database_id == nodedb_types::DatabaseId::DEFAULT && id.name == name)
            .map(|(_, entry)| entry.clone())
    }

    pub fn lookup_by_id(&self, id: &ArrayId) -> Option<ArrayCatalogEntry> {
        self.entries.get(id).cloned()
    }

    pub fn unregister_in_database(
        &mut self,
        tenant_id: nodedb_types::TenantId,
        database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Option<ArrayCatalogEntry> {
        self.entries
            .remove(&ArrayId::in_database(tenant_id, database_id, name))
    }

    pub fn all_entries(&self) -> Vec<ArrayCatalogEntry> {
        self.entries.values().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
