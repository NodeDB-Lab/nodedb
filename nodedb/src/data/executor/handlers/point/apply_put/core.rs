// SPDX-License-Identifier: BUSL-1.1

//! Shared "apply a PointPut inside an externally-owned transaction" helper.
//!
//! This is called by PointPut and by any composite path (triggers, UPSERT)
//! that needs document write + index + stats side-effects atomically.

use redb::WriteTransaction;

use crate::data::executor::core_loop::CoreLoop;

use crate::data::executor::handlers::transaction::undo::UndoEntry;

use super::{
    PreparedPointPut,
    types::{PointPutOutcome, PointPutParams},
};

impl CoreLoop {
    /// Apply a PointPut within an externally-owned WriteTransaction. Stores
    /// the document, auto-indexes text, updates stats, populates the doc
    /// cache. Does NOT commit — on `Err` the caller MUST drop `txn`
    /// uncommitted, or a row publishes with indexes nothing re-derives.
    ///
    /// The R-tree, vector and sparse writes are in memory, so dropping `txn`
    /// does not reverse them. On `Err` this function has
    /// already reversed its own. On `Ok` they come back as
    /// `PointPutOutcome::memory_undo`: a caller that abandons the write after
    /// this returns reverses them with `undo_memory_effects`.
    ///
    /// Canonical document decoding and derived storage complete before the caller commits.
    pub(in crate::data::executor) fn apply_point_put(
        &mut self,
        txn: &WriteTransaction,
        params: PointPutParams<'_>,
    ) -> crate::Result<PointPutOutcome> {
        let prepared: PreparedPointPut<'_> = self.prepare_point_put(txn, params)?;
        self.apply_prepared_point_put(txn, prepared)
    }

    /// The in-memory index writes of one put: the R-tree, the vector
    /// indexes, and the sparse-vector indexes. Each step pushes an undo entry
    /// onto `undo` for every mutation it makes, also when it fails part-way.
    pub(super) fn apply_point_put_memory_indexes(
        &mut self,
        put: MemoryIndexPut<'_>,
        undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<()> {
        let MemoryIndexPut {
            database_id,
            tid,
            collection,
            storage_key,
            value,
            wal_lsn,
            sys_from,
            replaces_row,
        } = put;
        self.apply_point_put_spatial(
            super::index::SpatialIndexPut {
                database_id,
                tid,
                collection,
                storage_key,
                value,
                sys_from,
            },
            undo,
        )?;
        self.apply_point_put_vector_indexes(
            crate::data::executor::handlers::point::apply_put::VectorIndexPutParams {
                database_id,
                tid,
                collection,
                storage_key,
                value,
                wal_lsn,
                sys_from,
                replaces_row,
            },
            undo,
        )?;
        // A body carries no multi-vector document, so a write that replaces
        // the row ends the row's documents, as a delete does.
        if replaces_row {
            undo.extend(
                self.end_document_multi_vectors(
                    database_id,
                    tid,
                    collection,
                    storage_key,
                    sys_from,
                )
                .into_iter()
                .map(super::VectorIndexDelta::into_delete_undo),
            );
        }
        // No-op unless the strict schema declares a `SparseVector` column.
        self.apply_point_put_sparse_indexes(
            super::SparseIndexPut {
                database_id,
                tid,
                collection,
                storage_key,
                value,
                sys_from,
            },
            undo,
        );
        Ok(())
    }
}

/// Inputs to `apply_point_put_memory_indexes`. `wal_lsn` is `0` when the
/// write carries no LSN.
pub(super) struct MemoryIndexPut<'a> {
    pub(super) database_id: u64,
    pub(super) tid: u64,
    pub(super) collection: &'a str,
    pub(super) storage_key: crate::engine::document::store::StorageKey,
    pub(super) value: &'a [u8],
    pub(super) wal_lsn: u64,
    /// The row version's system-time ordinal: the index entries the write
    /// replaces end there, the ones it adds start there.
    pub(super) sys_from: i64,
    /// Whether the write replaces a stored row: the row's multi-vector
    /// documents end at `sys_from`, as an update ends them.
    pub(super) replaces_row: bool,
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
