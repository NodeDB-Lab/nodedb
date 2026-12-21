// SPDX-License-Identifier: BUSL-1.1

//! Install of the index state a snapshot carries beside its rows: each
//! vector index's history, each sparse vector index, and each spatial
//! R-tree. Every index keeps its system-time history, so a follower that
//! installed the snapshot answers a read at any retained cut as the source
//! does. An image replaces the local index of its collection and field.

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::spatial::RTree;
use crate::engine::vector::sparse::SparseInvertedIndex;
use crate::types::{DatabaseId, FieldIndexImage, TenantDataSnapshot, TenantId, VectorIndexHistory};

/// The error for a snapshot index section that does not decode.
fn undecodable(section: &str, key: &str, detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("restore: {section} '{key}' does not decode: {detail}"),
    }
}

/// The history of the vector index the snapshot keys `key`. An index the
/// snapshot carries no history for has none: every live row is visible at
/// every cut.
pub(super) fn vector_history_of(
    snap: &TenantDataSnapshot,
    key: &str,
) -> crate::Result<VectorIndexHistory> {
    match snap.vector_versions.iter().find(|(k, _)| k == key) {
        Some((_, bytes)) => {
            zerompk::from_msgpack(bytes).map_err(|e| undecodable("vector history", key, e))
        }
        None => Ok(VectorIndexHistory::default()),
    }
}

impl CoreLoop {
    /// Install every sparse vector index and spatial R-tree `snap` carries.
    /// The first image that does not decode fails the restore.
    pub(super) fn install_index_images(&mut self, snap: &TenantDataSnapshot) -> crate::Result<()> {
        for (key, bytes) in &snap.sparse_vectors {
            let image: FieldIndexImage = zerompk::from_msgpack(bytes)
                .map_err(|e| undecodable("sparse vector index", key, e))?;
            let index = SparseInvertedIndex::from_checkpoint(&image.index).ok_or_else(|| {
                undecodable(
                    "sparse vector index",
                    key,
                    format_args!("field '{}' holds no index", image.field),
                )
            })?;
            // A direct sparse write has no document version, so its ordinals
            // fold into the shared clock here.
            if let Some(newest) = index.history().newest_ordinal() {
                self.observe_bitemporal_ordinal(newest);
            }
            self.sparse_vector_indexes.insert(
                (
                    DatabaseId::new(image.database_id),
                    TenantId::new(image.tenant_id),
                    image.collection,
                    image.field,
                ),
                index,
            );
            self.checkpoint_coordinator.mark_dirty("vector", 1);
        }
        for (key, bytes) in &snap.spatial_indexes {
            let image: FieldIndexImage =
                zerompk::from_msgpack(bytes).map_err(|e| undecodable("spatial index", key, e))?;
            let db = DatabaseId::new(image.database_id);
            let tid = TenantId::new(image.tenant_id);
            let memory = nodedb_mem::ScopedMemory::new(
                self.governor.clone(),
                db,
                tid,
                nodedb_mem::EngineId::Spatial,
            );
            let rtree = RTree::from_checkpoint(&image.index, None, memory)?;
            let FieldIndexImage {
                collection,
                field,
                doc_entries,
                ..
            } = image;
            self.spatial_doc_map.retain(|(d, t, c, f, _), _| {
                !(*d == db && *t == tid && *c == collection && *f == field)
            });
            for (entry_id, doc_id) in doc_entries {
                self.spatial_doc_map.insert(
                    (db, tid, collection.clone(), field.clone(), entry_id),
                    doc_id,
                );
            }
            self.spatial_indexes
                .insert((db, tid, collection, field), rtree);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "index_images_tests.rs"]
mod tests;
