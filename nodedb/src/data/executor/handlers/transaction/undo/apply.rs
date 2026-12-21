// SPDX-License-Identifier: BUSL-1.1

//! Per-engine undo entry application logic.
//!
//! Each `apply_undo_*` method handles one engine family's undo entries.
//! All methods return an [`UndoError`] on fatal failure, and the caller
//! escalates it to a typed `RollbackFailed` response.

use tracing::error;

use crate::data::executor::core_loop::CoreLoop;

use super::{TimerRestore, TimeseriesIngestUndo, UndoEntry, UndoError};

impl CoreLoop {
    // ── Vector ───────────────────────────────────────────────────────────────

    pub(super) fn apply_undo_vector(
        &mut self,
        _tid: u64,
        entry_index: usize,
        entry: UndoEntry,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::InsertVector {
                index_key,
                vector_id,
                collection,
                field,
                doc_id,
            } => match self.vector_collections.get_mut(&index_key) {
                Some(index) => {
                    index.delete(vector_id);
                    // Reverse the forward insert's `vector_doc_map` write —
                    // without this a rolled-back insert leaves a stale
                    // doc→vector_id mapping behind (unbounded leak), mirroring
                    // `apply_undo_spatial`'s `spatial_doc_map.remove`. `None`
                    // `doc_id` marks the direct primary-vector write path
                    // (`PhysicalPlan::Vector`), which never populates
                    // `vector_doc_map` — skip the mutation for that path.
                    if let Some(doc_id) = doc_id {
                        self.vector_doc_map.remove(&(
                            index_key.0,
                            index_key.1,
                            collection,
                            field,
                            doc_id,
                        ));
                    }
                    Ok(())
                }
                None => {
                    let err = UndoError::mismatch(
                        entry_index,
                        format!(
                            "vector index {index_key:?} not found during undo of vector \
                             insert {vector_id}"
                        ),
                    );
                    error!(
                        core = self.core_id,
                        entry_index,
                        error = %err,
                        "transaction undo: vector index missing; shard state unknown"
                    );
                    Err(err)
                }
            },
            UndoEntry::DeleteVector {
                index_key,
                vector_id,
                collection,
                field,
                doc_id,
                node_deleted,
            } => {
                // The forward delete dropped the node's surrogate binding
                // with its tombstone, so a document node gets both back.
                // A search hit on an unbound node resolves to no row.
                // A node the forward delete found dead stays dead.
                if node_deleted {
                    let Some(index) = self.vector_collections.get_mut(&index_key) else {
                        let err = UndoError::mismatch(
                            entry_index,
                            format!(
                                "vector index {index_key:?} not found during undo of vector \
                                 delete {vector_id}"
                            ),
                        );
                        error!(
                            core = self.core_id,
                            entry_index,
                            error = %err,
                            "transaction undo: vector index missing; shard state unknown"
                        );
                        return Err(err);
                    };
                    let restored = match doc_id {
                        Some(doc_id) => index.undelete_bound(vector_id, doc_id.surrogate()),
                        None => index.undelete(vector_id),
                    };
                    if !restored {
                        return Err(UndoError::mismatch(
                            entry_index,
                            format!(
                                "vector index {index_key:?} holds no tombstone for node \
                                 {vector_id} during undo of vector delete"
                            ),
                        ));
                    }
                }
                // Restore the `vector_doc_map` entry the forward delete
                // removed — without this a rolled-back delete leaves the
                // doc→vector reverse lookup missing, so a later delete of
                // the same document can never find (and soft-delete) its
                // vector: a permanent orphan. Mirrors
                // `apply_undo_spatial`'s `spatial_doc_map.insert`. `None`
                // `doc_id` marks the direct primary-vector write path,
                // which never populates `vector_doc_map` — skip it there.
                if let Some(doc_id) = doc_id {
                    self.vector_doc_map.insert(
                        (index_key.0, index_key.1, collection, field, doc_id),
                        vector_id,
                    );
                }
                Ok(())
            }
            UndoEntry::DisplacedVector {
                index_key,
                vector_id,
                surrogate,
            } => {
                let restored = self
                    .vector_collections
                    .get_mut(&index_key)
                    .is_some_and(|index| index.undelete_bound(vector_id, surrogate));
                if restored {
                    Ok(())
                } else {
                    Err(UndoError::mismatch(
                        entry_index,
                        format!(
                            "vector index {index_key:?} cannot restore displaced node \
                             {vector_id}: index missing or node holds no tombstone"
                        ),
                    ))
                }
            }
            UndoEntry::EndedMultiVector {
                index_key,
                document,
                members,
                ended,
            } => {
                let restored = self
                    .vector_collections
                    .get_mut(&index_key)
                    .is_some_and(|index| index.revive_multi_vector(document, members, &ended));
                if restored {
                    Ok(())
                } else {
                    Err(UndoError::mismatch(
                        entry_index,
                        format!(
                            "vector index {index_key:?} cannot revive multi-vector document \
                             {document:?}: index missing or a node holds no tombstone"
                        ),
                    ))
                }
            }
            _ => Err(UndoError::mismatch(
                entry_index,
                "apply_undo_vector called with non-vector entry",
            )),
        }
    }

    // ── Columnar ─────────────────────────────────────────────────────────────

    pub(super) fn apply_undo_columnar(
        &mut self,
        entry_index: usize,
        entry: UndoEntry,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::ColumnarInsert {
                collection_key,
                row_count_before,
                inserted_pks,
                displaced,
            } => {
                match self.columnar_engines.get_mut(&collection_key) {
                    Some(engine) => {
                        engine.rollback_memtable_inserts(
                            row_count_before,
                            &inserted_pks,
                            &displaced,
                        );
                        Ok(())
                    }
                    None => {
                        // Engine absent: no in-memory state to roll back.
                        // This is safe — if the engine was never created, no rows were inserted.
                        Ok(())
                    }
                }
            }
            UndoEntry::ColumnarUpdate {
                collection_key,
                row_count_before,
                inserted_pks,
                displaced,
                restored,
            } => {
                if let Some(engine) = self.columnar_engines.get_mut(&collection_key) {
                    // 1. Remove the appended replacement rows (mirrors ColumnarInsert).
                    engine.rollback_memtable_inserts(row_count_before, &inserted_pks, &displaced);
                    // 2. Restore the tombstoned originals.
                    engine.restore_deleted_rows(&restored);
                }
                // Engine absent: no in-memory state to roll back.
                Ok(())
            }
            UndoEntry::ColumnarDelete {
                collection_key,
                restored,
            } => {
                if let Some(engine) = self.columnar_engines.get_mut(&collection_key) {
                    engine.restore_deleted_rows(&restored);
                }
                // Engine absent: no in-memory state to roll back.
                Ok(())
            }
            _ => Err(UndoError::mismatch(
                entry_index,
                "apply_undo_columnar called with non-columnar entry",
            )),
        }
    }

    // ── Timeseries ───────────────────────────────────────────────────────────

    pub(super) fn apply_undo_timeseries(
        &mut self,
        entry_index: usize,
        entry: UndoEntry,
        timer: TimerRestore,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::TimeseriesIngest(token) => {
                self.restore_timeseries_ingest_preimage(entry_index, token, timer)
            }
            _ => Err(UndoError::mismatch(
                entry_index,
                "apply_undo_timeseries called with non-timeseries entry",
            )),
        }
    }

    pub(super) fn restore_timeseries_ingest_preimage(
        &mut self,
        entry_index: usize,
        token: TimeseriesIngestUndo,
        timer: TimerRestore,
    ) -> Result<(), UndoError> {
        let TimeseriesIngestUndo {
            collection_key,
            memtable_before,
            memtable_config_before,
            memtable_memory_bytes_before,
            last_value_cache_before,
            series_catalog_before,
            last_ts_ingest_before,
            reservation_bytes_before,
        } = token;

        // Commit-deferred ingest must not touch reservations. Treat a mismatch
        // as fatal rather than dropping/recharging a token and corrupting the
        // governor's accounting during a failed transaction.
        let reservation_now = self
            .columnar_memtable_mem
            .get(&collection_key)
            .map(nodedb_mem::ReservationToken::size);
        if reservation_now != reservation_bytes_before {
            return Err(UndoError::mismatch(
                entry_index,
                format!(
                    "timeseries reservation changed during deferred ingest for {:?}: before {:?}, now {:?}",
                    collection_key, reservation_bytes_before, reservation_now
                ),
            ));
        }

        match (
            memtable_before,
            memtable_config_before,
            memtable_memory_bytes_before,
        ) {
            (Some(snapshot), Some(config), Some(memory_bytes)) => {
                let mut restored =
                    crate::engine::timeseries::columnar_memtable::ColumnarMemtable::from_snapshot(
                        snapshot, config,
                    )
                    .map_err(|error| {
                        UndoError::failed(
                            entry_index,
                            "restoring the timeseries memtable snapshot",
                            error,
                        )
                    })?;
                restored.restore_memory_bytes_for_undo(memory_bytes);
                self.columnar_memtables
                    .insert(collection_key.clone(), restored);
            }
            (None, None, None) => {
                self.columnar_memtables.remove(&collection_key);
            }
            _ => {
                return Err(UndoError::mismatch(
                    entry_index,
                    "timeseries undo token has inconsistent memtable pre-image fields",
                ));
            }
        }

        match last_value_cache_before {
            Some(cache) => {
                self.ts_last_value_caches
                    .insert(collection_key.clone(), cache);
            }
            None => {
                self.ts_last_value_caches.remove(&collection_key);
            }
        }
        match series_catalog_before {
            Some(catalog) => {
                self.ts_series_catalogs
                    .insert(collection_key.clone(), catalog);
            }
            None => {
                self.ts_series_catalogs.remove(&collection_key);
            }
        }
        self.last_ts_ingest = timer.resolve(self.last_ts_ingest, last_ts_ingest_before);
        Ok(())
    }
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
