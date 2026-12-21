// SPDX-License-Identifier: BUSL-1.1

//! The stored-bytes counter of the sparse file.
//!
//! The counted tables of the sparse file are the user-data tables keyed by
//! `(database_id, tenant_id, collection, …)`:
//!
//! - `documents_versioned` and `indexes_versioned`: every row version and
//!   index entry version, tombstones and erasures included;
//! - the full-text tables `text.postings`, `text.doc_lengths`,
//!   `text.doc_terms`, `text.doc_fields`, `text.segments`,
//!   `text.live_from`, `text.live_by_from` and `text.ended`.
//!
//! Summary and configuration tables do not count: `column_stats`,
//! `text.stats` and `text.meta` hold per-index aggregates and settings, not
//! stored rows. Internal tables do not count either: `chain_heads`,
//! `crdt_dead_letters`, `write_set_captures`, `document_history_bytes` and
//! `storage_bytes` itself.

use crate::engine::sparse::btree::SparseEngine;
use crate::engine::sparse::btree::redb_err;
use crate::engine::storage_bytes::{
    DroppedScope, StorageBytesRow, retire_storage_bytes, storage_bytes_snapshot,
};

/// The sparse file's name in counter errors and reports.
pub(crate) const SPARSE_COUNTER: &str = "sparse";

impl SparseEngine {
    /// Every collection's stored bytes in this file's counted tables, one
    /// row per collection holding bytes. Cost is the number of counter rows.
    pub fn storage_bytes_snapshot(&self) -> crate::Result<Vec<StorageBytesRow>> {
        storage_bytes_snapshot(&self.db, SPARSE_COUNTER)
    }

    /// Remove the counter rows of `scope` once its document, index and
    /// full-text rows are all dropped. A row left holding bytes is reported
    /// before it goes. Returns the number of rows removed.
    pub fn retire_storage_bytes(&self, scope: DroppedScope<'_>) -> crate::Result<usize> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn retire storage bytes", e))?;
        let removed = retire_storage_bytes(&txn, SPARSE_COUNTER, scope)?;
        txn.commit()
            .map_err(|e| redb_err("commit retire storage bytes", e))?;
        Ok(removed)
    }
}

#[cfg(test)]
#[path = "storage_bytes_tests.rs"]
mod tests;
