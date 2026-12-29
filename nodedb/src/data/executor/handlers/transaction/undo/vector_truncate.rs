// SPDX-License-Identifier: BUSL-1.1

//! Undo of a vector-primary `TRUNCATE`: a live one, or one a committed redo
//! record installs.
//!
//! A truncate removes the mmap files of the collection's sealed segments, so
//! it cannot be reversed after the fact. Before the truncate runs, its
//! caller detaches the collection whole and puts an empty collection with
//! the same configuration in its place; the truncate then empties that one.
//! The caller also records the version floor and the full-text footprint of
//! every sidecar row. The undo puts the detached collection and the text back
//! and removes the tombstone the truncate appended to each sidecar row
//! ([`super::row_version`]). Once the
//! truncate finished, the detached collection is truncated for good, which
//! removes its segment files.

use nodedb_types::{StorageKey, Surrogate};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::engine::vector::collection::VectorCollection;

use super::fts_doc::FtsDocUndo;
use super::row_version::{RowVersionFloor, WrittenRows};
use super::{UndoEntry, UndoError};

/// The collection and sidecar rows a truncate would remove.
pub(in crate::data::executor) struct VectorTruncateUndo {
    pub index_key: VectorIndexKey,
    pub tid: u64,
    pub collection: String,
    /// `None` when the index did not exist.
    pub prior: Option<VectorCollection>,
    /// Every live sidecar row and its newest version before the truncate.
    pub sidecars: Vec<RowVersionFloor>,
    /// The full-text footprint of every live row. Empty for a collection
    /// with no text.
    pub texts: Vec<FtsDocUndo>,
}

impl CoreLoop {
    /// Detach the collection at `index_key` and record the version floor of
    /// every sidecar row of `collection`, leaving an empty collection with
    /// the same configuration for the truncate to empty.
    pub(in crate::data::executor) fn detach_vector_collection_for_truncate(
        &mut self,
        index_key: &VectorIndexKey,
        tid: u64,
        collection: &str,
    ) -> crate::Result<UndoEntry> {
        let surrogates = self
            .scan_vector_sidecar_matches(index_key.0.as_u64(), tid, collection, &[])
            .map_err(crate::Error::DataPlane)?;
        self.detach_vector_rows_for_truncate(index_key, tid, collection, &surrogates)
    }

    /// [`Self::detach_vector_collection_for_truncate`] for a caller that
    /// already read `surrogates`, every live sidecar row of `collection`.
    /// Nothing changed when it fails.
    pub(in crate::data::executor) fn detach_vector_rows_for_truncate(
        &mut self,
        index_key: &VectorIndexKey,
        tid: u64,
        collection: &str,
        surrogates: &[Surrogate],
    ) -> crate::Result<UndoEntry> {
        let database_id = index_key.0.as_u64();
        let mut sidecars = Vec::with_capacity(surrogates.len());
        for &surrogate in surrogates {
            let key = StorageKey::for_surrogate(surrogate);
            sidecars.push(self.row_version_floor(database_id, tid, collection, key)?);
        }
        let texts = self.capture_vector_rows_text(database_id, tid, collection, surrogates)?;
        let prior = match self.vector_collections.get(index_key) {
            Some(coll) => {
                let empty = coll.detached_empty();
                self.vector_collections.insert(index_key.clone(), empty)
            }
            None => None,
        };
        Ok(UndoEntry::VectorTruncate(Box::new(VectorTruncateUndo {
            index_key: index_key.clone(),
            tid,
            collection: collection.to_string(),
            prior,
            sidecars,
            texts,
        })))
    }

    /// Put the detached collection back and remove the sidecar tombstones the
    /// truncate appended.
    pub(super) fn apply_undo_vector_truncate(
        &mut self,
        entry_index: usize,
        undo: VectorTruncateUndo,
    ) -> Result<(), UndoError> {
        let VectorTruncateUndo {
            index_key,
            tid,
            collection,
            prior,
            sidecars,
            texts,
        } = undo;
        let database_id = index_key.0.as_u64();
        match prior {
            Some(coll) => {
                self.vector_collections.insert(index_key, coll);
            }
            None => {
                self.vector_collections.remove(&index_key);
            }
        }
        self.remove_written_row_versions(
            WrittenRows {
                entry_index,
                database_id,
                tid,
                collection: &collection,
            },
            &sidecars,
        )?;
        self.apply_undo_vector_rows_text(entry_index, texts)
    }

    /// Truncate for good every collection a finished truncate detached,
    /// removing the mmap files of its sealed segments.
    pub(in crate::data::executor) fn finalize_vector_truncates<'a>(
        &mut self,
        undo_log: impl IntoIterator<Item = &'a mut UndoEntry>,
    ) {
        for entry in undo_log {
            if let UndoEntry::VectorTruncate(undo) = entry
                && let Some(prior) = undo.prior.as_mut()
            {
                prior.truncate();
            }
        }
    }
}

#[cfg(test)]
#[path = "vector_truncate_tests.rs"]
mod tests;
