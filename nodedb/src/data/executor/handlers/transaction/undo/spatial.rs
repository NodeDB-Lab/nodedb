// SPDX-License-Identifier: BUSL-1.1

//! Spatial-engine undo entry application logic.
//!
//! Spatial index mutations are IN-MEMORY (the per-field R-tree in
//! `spatial_indexes` plus the reverse `spatial_doc_map`), so an aborted redb
//! write transaction does NOT reverse them — they require explicit undo. This
//! mirrors the vector-index undo path (`apply_undo_vector`).
//!
//! Returns an [`UndoError`] on fatal failure, and the caller escalates it to
//! a typed `RollbackFailed` response.

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId};

use super::{UndoEntry, UndoError};

impl CoreLoop {
    /// The undo of the SRID fix the next write into `field` makes, or `None`
    /// when the index already has a fixed SRID.
    pub(in crate::data::executor) fn spatial_srid_fix_undo(
        &self,
        database_id: DatabaseId,
        tid: u64,
        collection: &str,
        field: &str,
    ) -> Option<UndoEntry> {
        let key = (
            database_id,
            TenantId::new(tid),
            collection.to_string(),
            field.to_string(),
        );
        let fixed = self
            .spatial_indexes
            .get(&key)
            .is_some_and(|rtree| rtree.srid_fixed());
        (!fixed).then_some(UndoEntry::SpatialSridFix { key })
    }

    pub(super) fn apply_undo_spatial(
        &mut self,
        entry_index: usize,
        entry: UndoEntry,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::SpatialSridFix { key } => {
                if let Some(rtree) = self.spatial_indexes.get_mut(&key) {
                    rtree.release_srid();
                }
                Ok(())
            }
            UndoEntry::SpatialInsert { key, entry_id } => {
                // Reverse a forward spatial insert: drop the R-tree entry and
                // its reverse map record. A missing index means the entry was
                // never created (nothing to undo) — safe no-op.
                if let Some(rtree) = self.spatial_indexes.get_mut(&key) {
                    rtree.forget(entry_id);
                }
                self.spatial_doc_map
                    .remove(&(key.0, key.1, key.2, key.3, entry_id));
                Ok(())
            }
            UndoEntry::SpatialEndedInsert {
                key,
                entry_id,
                sys_to,
            } => {
                if let Some(rtree) = self.spatial_indexes.get_mut(&key) {
                    rtree.forget_ended(entry_id, sys_to);
                }
                Ok(())
            }
            UndoEntry::SpatialDelete {
                key,
                entry_id,
                bbox,
                document_id,
                srid,
                sys_from,
                sys_to,
            } => {
                // Reverse a forward spatial removal: re-insert the entry with
                // its captured bbox and re-populate the reverse map, matching
                // the forward `apply_point_put_spatial` insert shape. Undo
                // runs in reverse, so every later insert into this tree is
                // already gone and the tree binds back to `srid`.
                let memory = nodedb_mem::ScopedMemory::new(
                    self.governor.clone(),
                    key.0,
                    key.1,
                    nodedb_mem::EngineId::Spatial,
                );
                let rtree = self
                    .spatial_indexes
                    .entry(key.clone())
                    .or_insert_with(|| crate::engine::spatial::RTree::new(memory, srid));
                rtree.bind_srid(srid).map_err(|m| {
                    UndoError::failed(
                        entry_index,
                        format!("re-inserting a spatial entry into '{}.{}'", key.2, key.3),
                        crate::Error::MixedSrid {
                            collection: key.2.clone(),
                            field: key.3.clone(),
                            index_srid: m.index.code(),
                            row_srid: m.entry.code(),
                        },
                    )
                })?;
                // The entry the forward removal ended at `sys_to` leaves
                // the history and is live from its start again.
                rtree.reverse_end(entry_id, bbox, sys_from, sys_to);
                self.spatial_doc_map
                    .insert((key.0, key.1, key.2, key.3, entry_id), document_id);
                Ok(())
            }
            _ => unreachable!("apply_undo_spatial called with non-spatial entry"),
        }
    }
}

#[cfg(test)]
#[path = "spatial_tests.rs"]
mod tests;
