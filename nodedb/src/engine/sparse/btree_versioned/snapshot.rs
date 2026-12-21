// SPDX-License-Identifier: BUSL-1.1

//! Tenant export and raw import of the versioned document and index tables.
//!
//! Every document collection stores its rows and index entries only in
//! these tables. Keys and values move verbatim: every version keeps its
//! system time.

use redb::TableDefinition;

use super::doc::DOCUMENTS_VERSIONED;
use super::history_bytes::{VersionedDelta, apply_versioned_delta, insert_versioned_counted};
use super::index::INDEXES_VERSIONED;
use crate::engine::sparse::btree::{SparseEngine, redb_err};

impl SparseEngine {
    /// Every document version of `tenant_id` in `database_id`, as
    /// `("{db}:{tid}:{coll}:{doc_id}\x00{sys_from:020}", versioned value)`.
    pub fn scan_versioned_documents_for_tenant(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        self.scan_table_for_tenant(
            DOCUMENTS_VERSIONED,
            database_id,
            tenant_id,
            "versioned document scan",
        )
    }

    /// Every versioned index entry of `tenant_id` in `database_id`.
    pub fn scan_versioned_indexes_for_tenant(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        self.scan_table_for_tenant(
            INDEXES_VERSIONED,
            database_id,
            tenant_id,
            "versioned index scan",
        )
    }

    /// Install one document version under its exported key.
    pub fn put_versioned_document_raw(&self, key: &str, value: &[u8]) -> crate::Result<()> {
        self.put_table_raw(DOCUMENTS_VERSIONED, key, value)
    }

    /// Install one versioned index entry under its exported key.
    pub fn put_versioned_index_raw(&self, key: &str, value: &[u8]) -> crate::Result<()> {
        self.put_table_raw(INDEXES_VERSIONED, key, value)
    }

    fn put_table_raw(
        &self,
        table_def: TableDefinition<'static, &'static str, &'static [u8]>,
        key: &str,
        value: &[u8],
    ) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        let mut delta = VersionedDelta::default();
        {
            let mut table = txn
                .open_table(table_def)
                .map_err(|e| redb_err("open table", e))?;
            insert_versioned_counted(&mut table, key, value, &mut delta)?;
        }
        apply_versioned_delta(&txn, delta)?;
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod tests;
