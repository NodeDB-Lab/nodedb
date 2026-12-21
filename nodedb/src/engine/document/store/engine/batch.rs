// SPDX-License-Identifier: BUSL-1.1

//! `DocumentEngine` struct, constructor, registration, and index lookups.

use std::collections::HashMap;

use nodedb_types::OrdinalClock;

use crate::engine::document::store::StorageKey;
use crate::engine::document::store::config::CollectionConfig;
use crate::engine::sparse::btree::SparseEngine;

pub struct DocumentEngine<'a> {
    pub(super) sparse: &'a SparseEngine,
    pub(super) database_id: u64,
    pub(super) tenant_id: u64,
    pub(super) configs: HashMap<String, CollectionConfig>,
    /// System-time ordinals for this struct API's writes. The `CoreLoop`
    /// write paths stamp from the core's shared clock instead, so this clock
    /// never reaches a Calvin or replicated write.
    pub(super) clock: OrdinalClock,
}

impl<'a> DocumentEngine<'a> {
    pub fn new(sparse: &'a SparseEngine, database_id: u64, tenant_id: u64) -> Self {
        Self {
            sparse,
            database_id,
            tenant_id,
            configs: HashMap::new(),
            clock: OrdinalClock::new(),
        }
    }

    /// Register a collection configuration with index paths.
    pub fn register_collection(&mut self, config: CollectionConfig) {
        self.configs.insert(config.name.clone(), config);
    }

    /// Drop all secondary index entries for a field across the entire
    /// collection: every value, every row, every version.
    pub fn drop_field_index(&self, collection: &str, field: &str) -> crate::Result<usize> {
        let txn = self.sparse.begin_write()?;
        let removed = self.sparse.versioned_index_drop_field_in_txn(
            &txn,
            self.database_id,
            self.tenant_id,
            collection,
            field,
        )?;
        txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("commit index drop: {e}"),
        })?;
        Ok(removed)
    }

    /// The documents whose version visible at `sys_cutoff` (`None` =
    /// current) holds exactly `value` under the index `path`, in doc-id
    /// order. Every match is returned.
    pub fn index_lookup(
        &self,
        collection: &str,
        path: &str,
        value: &str,
        sys_cutoff: Option<i64>,
    ) -> crate::Result<Vec<StorageKey>> {
        self.sparse.versioned_index_lookup_as_of(
            self.database_id,
            self.tenant_id,
            collection,
            path,
            value,
            sys_cutoff,
        )
    }
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
