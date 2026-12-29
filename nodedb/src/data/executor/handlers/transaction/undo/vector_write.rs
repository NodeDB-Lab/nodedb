// SPDX-License-Identifier: BUSL-1.1

//! Undo of one vector write a committed redo record installs: an HNSW or
//! IVF-PQ insert, a delete by node or by surrogate, a multi-vector write, or a
//! vector-primary row write.
//!
//! The pre-image is taken before the write: the collection's write mark
//! (`VectorCollection::write_mark`, which covers a trained IVF-PQ index too),
//! and for a vector-primary collection the version floor of every named
//! sidecar row, the payload bitmap entries and the full-text footprint of
//! every named row. The undo
//! withdraws every node the write inserted, puts every binding and tombstone
//! back, removes the sidecar version the write appended
//! ([`super::row_version`]) and restores the bitmap entries and the text.
//! A collection
//! the write created is removed again.

use std::collections::HashMap;

use nodedb_types::{StorageKey, Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::engine::vector::collection::VectorWriteMark;

use super::fts_doc::FtsDocUndo;
use super::row_version::{RowVersionFloor, WrittenRows};
use super::{UndoEntry, UndoError};

/// The pre-image of one vector write.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct VectorWriteUndo {
    pub index_key: VectorIndexKey,
    pub tid: u64,
    /// The collection name the sidecars are stored under.
    pub collection: String,
    /// `None` when the collection did not exist before the write.
    pub mark: Option<VectorWriteMark>,
    /// Whether the write found no `vector_params` entry for the key.
    pub params_absent: bool,
    /// The sidecar row of every named surrogate and its newest version
    /// before the write. Empty for a write that stores no sidecar.
    pub sidecars: Vec<RowVersionFloor>,
    /// Payload bitmap rows of the named nodes that were live.
    pub payload_rows: Vec<(u32, HashMap<String, Value>)>,
    /// The full-text footprint of every named surrogate. Empty for a write
    /// that stores no sidecar, or a collection with no text.
    pub texts: Vec<FtsDocUndo>,
}

/// What one vector write names.
pub(in crate::data::executor) struct VectorWriteTarget<'a> {
    pub index_key: &'a VectorIndexKey,
    pub tid: u64,
    pub collection: &'a str,
    pub surrogates: &'a [Surrogate],
    pub ids: &'a [u32],
    /// Whether the write stores sidecar rows (a vector-primary write).
    pub sidecars: bool,
}

impl CoreLoop {
    /// Capture the pre-image of the vector write `target` names.
    pub(in crate::data::executor) fn capture_vector_write_undo(
        &self,
        target: VectorWriteTarget<'_>,
    ) -> crate::Result<UndoEntry> {
        let VectorWriteTarget {
            index_key,
            tid,
            collection,
            surrogates,
            ids,
            sidecars,
        } = target;
        let database_id = index_key.0.as_u64();
        let coll = self.vector_collections.get(index_key);
        let mut sidecar_rows = Vec::new();
        if sidecars {
            for &surrogate in surrogates {
                let key = StorageKey::for_surrogate(surrogate);
                sidecar_rows.push(self.row_version_floor(database_id, tid, collection, key)?);
            }
        }
        let texts = if sidecars {
            self.capture_vector_rows_text(database_id, tid, collection, surrogates)?
        } else {
            Vec::new()
        };
        let mut payload_rows = Vec::new();
        if let Some(coll) = coll.filter(|coll| !coll.payload.is_empty()) {
            let named = surrogates
                .iter()
                .filter_map(|s| coll.local_for_surrogate(*s).map(|id| (id, *s)))
                .chain(
                    ids.iter()
                        .filter_map(|id| coll.get_surrogate(*id).map(|s| (*id, s))),
                );
            for (id, surrogate) in named {
                if !coll.is_live(id) {
                    continue;
                }
                let key = StorageKey::for_surrogate(surrogate);
                if let Some(bytes) = self.sparse.get(database_id, tid, collection, &key)? {
                    let fields =
                        crate::data::executor::handlers::vector_upsert::decode_payload_lowercased(
                            &bytes,
                        )
                        .map_err(|e| crate::Error::Internal {
                            detail: format!("vector sidecar of {key} does not decode: {e}"),
                        })?;
                    payload_rows.push((id, fields));
                }
            }
        }
        Ok(UndoEntry::VectorWrite(Box::new(VectorWriteUndo {
            index_key: index_key.clone(),
            tid,
            collection: collection.to_string(),
            mark: coll.map(|coll| coll.write_mark(surrogates, ids)),
            params_absent: !self.vector_params.contains_key(index_key),
            sidecars: sidecar_rows,
            payload_rows,
            texts,
        })))
    }

    /// Reverse one vector write.
    pub(super) fn apply_undo_vector_write(
        &mut self,
        entry_index: usize,
        undo: VectorWriteUndo,
    ) -> Result<(), UndoError> {
        let VectorWriteUndo {
            index_key,
            tid,
            collection,
            mark,
            params_absent,
            sidecars,
            payload_rows,
            texts,
        } = undo;
        let database_id = index_key.0.as_u64();

        // The bitmap entries of the rows the write left behind go first: their
        // fields sit in the sidecars the write stored.
        if self
            .vector_collections
            .get(&index_key)
            .is_some_and(|coll| !coll.payload.is_empty())
        {
            for RowVersionFloor { key, .. } in &sidecars {
                let Some(coll) = self.vector_collections.get(&index_key) else {
                    break;
                };
                let Some(id) = coll.local_for_surrogate(key.surrogate()) else {
                    continue;
                };
                let current = self
                    .sparse
                    .get(database_id, tid, &collection, key)
                    .map_err(|e| {
                        UndoError::failed(entry_index, format!("reading the sidecar of {key}"), e)
                    })?;
                if let Some(bytes) = current
                    && let Ok(fields) =
                        crate::data::executor::handlers::vector_upsert::decode_payload_lowercased(
                            &bytes,
                        )
                    && let Some(coll) = self.vector_collections.get_mut(&index_key)
                {
                    coll.payload.delete_row(id, &fields);
                }
            }
        }

        match mark {
            Some(mark) => {
                let Some(coll) = self.vector_collections.get_mut(&index_key) else {
                    return Err(UndoError::mismatch(
                        entry_index,
                        format!(
                            "vector index {index_key:?} vanished before its write was rolled back"
                        ),
                    ));
                };
                if !coll.roll_back_to(mark) {
                    return Err(UndoError::mismatch(
                        entry_index,
                        format!(
                            "vector index {index_key:?} sealed or trained away the nodes a \
                             rolled-back write inserted"
                        ),
                    ));
                }
                for (id, fields) in &payload_rows {
                    coll.payload.insert_row(*id, fields);
                }
            }
            None => {
                self.vector_collections.remove(&index_key);
            }
        }
        if params_absent {
            self.vector_params.remove(&index_key);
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
}

#[cfg(test)]
#[path = "vector_write_tests.rs"]
mod tests;
