// SPDX-License-Identifier: BUSL-1.1

//! Undo of one sync-ingested spatial write (`SpatialOp::Insert` / `Delete`).
//!
//! Such a write replaces three things at once: the geometry row in the
//! sparse store, the entry in the field's R-tree, and its reverse
//! `spatial_doc_map` record. Before the write the undo records the row's
//! version floor and the R-tree entry. The undo removes the row version the
//! write appended ([`super::row_version`]) and puts the R-tree entry back.

use nodedb_types::{BoundingBox, StorageKey, Surrogate};

use super::row_version::{RowVersionFloor, WrittenRows};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::spatial_key::SpatialIndexKey;
use crate::types::{DatabaseId, TenantId};
use crate::util::fnv1a_hash;

use super::{UndoEntry, UndoError};

/// The pre-image of one spatial row.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct SpatialRowUndo {
    pub key: SpatialIndexKey,
    /// The geometry row and its newest version before the write.
    pub row: RowVersionFloor,
    /// The R-tree entry id the write keys on.
    pub entry_id: u64,
    /// The R-tree entry before the write, `None` when the field held no entry
    /// for the row.
    pub prior_entry: Option<SpatialPriorEntry>,
}

/// The live R-tree entry a spatial write replaces.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct SpatialPriorEntry {
    pub bbox: BoundingBox,
    /// The entry's reverse-map value.
    pub document_id: String,
    /// The SRID of the tree.
    pub srid: crate::engine::spatial::TreeSrid,
    /// The ordinal the live entry starts at.
    pub sys_from: i64,
}

impl CoreLoop {
    /// Capture the pre-image of the spatial row `surrogate` in `field` of
    /// `collection`.
    pub(in crate::data::executor) fn capture_spatial_row_undo(
        &self,
        database_id: DatabaseId,
        tid: u64,
        collection: &str,
        field: &str,
        surrogate: Surrogate,
    ) -> crate::Result<UndoEntry> {
        let storage_key = StorageKey::for_surrogate(surrogate);
        let row = self.row_version_floor(database_id.as_u64(), tid, collection, storage_key)?;
        let key: SpatialIndexKey = (
            database_id,
            TenantId::new(tid),
            collection.to_string(),
            field.to_string(),
        );
        let entry_id = fnv1a_hash(storage_key.to_string().as_bytes());
        let doc_map_key = (key.0, key.1, key.2.clone(), key.3.clone(), entry_id);
        let prior_entry = self
            .spatial_doc_map
            .get(&doc_map_key)
            .and_then(|document_id| {
                let rtree = self.spatial_indexes.get(&key)?;
                Some(SpatialPriorEntry {
                    bbox: rtree.get(entry_id)?.bbox,
                    document_id: document_id.clone(),
                    srid: rtree.tree_srid(),
                    sys_from: rtree.live_start(entry_id),
                })
            });
        Ok(UndoEntry::SpatialRow(Box::new(SpatialRowUndo {
            key,
            row,
            entry_id,
            prior_entry,
        })))
    }

    /// Remove the row version the write appended, and put the R-tree entry
    /// and the reverse-map record back.
    pub(super) fn apply_undo_spatial_row(
        &mut self,
        entry_index: usize,
        undo: SpatialRowUndo,
    ) -> Result<(), UndoError> {
        let SpatialRowUndo {
            key,
            row,
            entry_id,
            prior_entry,
        } = undo;
        let doc_map_key = (key.0, key.1, key.2.clone(), key.3.clone(), entry_id);
        // The ordinal of the version the write appended: the forward write
        // ended the prior R-tree entry there.
        let appended_at = self
            .sparse
            .versioned_latest_sys_from(key.0.as_u64(), key.1.as_u64(), &key.2, &row.key)
            .map_err(|e| {
                UndoError::failed(
                    entry_index,
                    format!("reading the written version of {} in '{}'", row.key, key.2),
                    e,
                )
            })?
            .filter(|sys| row.floor.is_none_or(|floor| *sys > floor));
        let written_at = match (appended_at, &prior_entry) {
            (Some(written_at), _) => written_at,
            // A delete of a second field finds the row already removed. It
            // appends no version, but it ends the field's entry.
            (None, Some(prior)) if !self.spatial_doc_map.contains_key(&doc_map_key) => self
                .spatial_indexes
                .get(&key)
                .and_then(|rtree| rtree.newest_end(entry_id, &prior.bbox))
                .unwrap_or(nodedb_spatial::rtree::UNVERSIONED),
            // The write touched neither the row nor its entry.
            (None, _) => return Ok(()),
        };
        self.remove_written_row_versions(
            WrittenRows {
                entry_index,
                database_id: key.0.as_u64(),
                tid: key.1.as_u64(),
                collection: &key.2,
            },
            std::slice::from_ref(&row),
        )?;

        if let Some(rtree) = self.spatial_indexes.get_mut(&key) {
            rtree.forget(entry_id);
        }
        match prior_entry {
            Some(SpatialPriorEntry {
                bbox,
                document_id,
                srid,
                sys_from,
            }) => {
                let memory = nodedb_mem::ScopedMemory::new(
                    self.governor.clone(),
                    key.0,
                    key.1,
                    nodedb_mem::EngineId::Spatial,
                );
                let (collection, field) = (key.2.clone(), key.3.clone());
                let rtree = self
                    .spatial_indexes
                    .entry(key)
                    .or_insert_with(|| crate::engine::spatial::RTree::new(memory, srid));
                // Undo runs in reverse, so the tree holds no later entry in
                // another SRID and binds back to the row's.
                rtree.bind_srid(srid).map_err(|m| {
                    UndoError::failed(
                        entry_index,
                        format!("restoring spatial entry in '{collection}.{field}'"),
                        crate::Error::MixedSrid {
                            collection: collection.clone(),
                            field: field.clone(),
                            index_srid: m.index.code(),
                            row_srid: m.entry.code(),
                        },
                    )
                })?;
                rtree.reverse_end(entry_id, bbox, sys_from, written_at);
                self.spatial_doc_map.insert(doc_map_key, document_id);
            }
            None => {
                self.spatial_doc_map.remove(&doc_map_key);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "spatial_row_tests.rs"]
mod tests;
