// SPDX-License-Identifier: BUSL-1.1

//! Rollback driver for the undo log.

use super::graph_node::NodeLabelsUndo;
use super::{TimerRestore, UndoEntry, UndoError};
use crate::data::executor::core_loop::CoreLoop;

impl CoreLoop {
    /// Roll back completed writes in reverse order.
    ///
    /// Returns `Ok(())` if all undo entries were applied successfully.
    ///
    /// Returns the [`UndoError`] of the first entry that does not reverse.
    /// Its index is the forward-order position of that entry. On error the
    /// caller **must** answer `RollbackFailed`. The core's state is then
    /// unknown: the core fail-stops when that response leaves it, and a
    /// restart rebuilds the state through WAL replay.
    ///
    /// A rollback lowers stored versions in a way no write note describes,
    /// and the newest-ordinal cache can hold a value read while the reversed
    /// writes stood. So the cache forgets every value, and the next read
    /// recomputes it from the restored storage.
    pub(in crate::data::executor) fn rollback_undo_log(
        &mut self,
        did: u64,
        tid: u64,
        undo_log: Vec<UndoEntry>,
    ) -> Result<(), UndoError> {
        if !undo_log.is_empty() {
            self.forget_newest_ordinals();
        }
        let total = undo_log.len();
        for (rev_idx, entry) in undo_log.into_iter().rev().enumerate() {
            // Convert reversed index back to original forward-order index for
            // diagnostics (makes it easier to correlate with the sub-plan that
            // produced this undo entry).
            let original_idx = total.saturating_sub(1 + rev_idx);
            self.apply_undo_entry(did, tid, original_idx, entry, TimerRestore::Exact)?;
        }
        Ok(())
    }

    /// Apply a single undo entry. An error is fatal: the shard's in-memory
    /// state is partially rolled back and must not serve writes.
    pub(in crate::data::executor) fn apply_undo_entry(
        &mut self,
        did: u64,
        tid: u64,
        entry_index: usize,
        entry: UndoEntry,
        timer: TimerRestore,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::ChainHead { collection, prior } => {
                self.undo_chain_hash(did, tid, &collection, entry_index, Some(prior))
            }
            UndoEntry::PutDocument { .. } | UndoEntry::DeleteDocument { .. } => {
                self.apply_undo_document(did, tid, entry_index, entry)
            }
            UndoEntry::HistoryVersion(undo) => {
                self.apply_undo_history_version(did, tid, entry_index, *undo)
            }
            UndoEntry::InsertVector { .. }
            | UndoEntry::DeleteVector { .. }
            | UndoEntry::DisplacedVector { .. }
            | UndoEntry::EndedMultiVector { .. } => self.apply_undo_vector(tid, entry_index, entry),
            UndoEntry::VectorCollectionCreated { index_key } => {
                self.vector_collections.remove(&index_key);
                Ok(())
            }
            UndoEntry::SpatialInsert { .. }
            | UndoEntry::SpatialEndedInsert { .. }
            | UndoEntry::SpatialDelete { .. }
            | UndoEntry::SpatialSridFix { .. } => self.apply_undo_spatial(entry_index, entry),
            UndoEntry::EdgeWrite(undo) => self.apply_undo_edge_write(entry_index, *undo),
            UndoEntry::EdgeCut(undo) => self.apply_undo_edge_cut(entry_index, *undo),
            UndoEntry::KvPut { .. }
            | UndoEntry::KvDelete { .. }
            | UndoEntry::KvTruncate { .. }
            | UndoEntry::KvHistory { .. } => self.apply_undo_kv(did, tid, entry_index, entry),
            UndoEntry::ColumnarInsert { .. }
            | UndoEntry::ColumnarUpdate { .. }
            | UndoEntry::ColumnarDelete { .. } => {
                let undone = self.apply_undo_columnar(entry_index, entry);
                // The undone version leaves the history charge.
                self.recharge_all_columnar_history();
                undone
            }
            UndoEntry::ColumnarEngineCreated { collection_key } => {
                self.columnar_engines.remove(&collection_key);
                self.columnar_flushed_segments.remove(&collection_key);
                self.columnar_flushed_surrogates.remove(&collection_key);
                self.release_quarantined_segments(
                    crate::storage::quarantine::QuarantineEngine::Columnar,
                    &collection_key,
                );
                self.recharge_columnar_history(&collection_key);
                Ok(())
            }
            UndoEntry::TimeseriesIngest(_) => self.apply_undo_timeseries(entry_index, entry, timer),
            UndoEntry::ColumnarTruncate(undo) => {
                self.apply_undo_columnar_truncate(entry_index, undo)
            }
            UndoEntry::TimeseriesTruncate(undo) => {
                self.apply_undo_timeseries_truncate(entry_index, *undo)
            }
            UndoEntry::TimeseriesEndedInstall(undo) => {
                self.apply_undo_ts_ended_install(entry_index, undo)
            }
            UndoEntry::TimeseriesTruncateFlush(undo) => {
                self.apply_undo_ts_flush(entry_index, *undo, timer)
            }
            UndoEntry::TimeseriesInstallFlush(undo) => {
                self.apply_undo_ts_install_flush(entry_index, *undo)
            }
            UndoEntry::ArrayInstallFlush(undo) => {
                self.apply_undo_array_install_flush(entry_index, *undo)
            }
            UndoEntry::StatsRestore { .. } => self.apply_undo_stats(entry_index, entry),
            UndoEntry::MarkNodeDeleted { .. } => self.apply_undo_mark_node(entry_index, entry),
            UndoEntry::SpatialRow(undo) => self.apply_undo_spatial_row(entry_index, *undo),
            UndoEntry::VectorWrite(undo) => self.apply_undo_vector_write(entry_index, *undo),
            UndoEntry::VectorPayloadRows(undo) => {
                self.apply_undo_vector_payload_rows(*undo);
                Ok(())
            }
            UndoEntry::CrdtCollection(undo) => self.apply_undo_crdt_collection(entry_index, *undo),
            UndoEntry::ArrayTiles { array_id, snapshot } => self
                .array_engine
                .restore_tiles(&array_id, snapshot)
                .map_err(|e| {
                    UndoError::failed(
                        entry_index,
                        format!("restoring the memtable tiles of array '{}'", array_id.name),
                        e,
                    )
                }),
            UndoEntry::SparseDoc {
                key,
                doc_id,
                prior,
                next_id,
            } => {
                match next_id {
                    Some(next_id) => {
                        if let Some(index) = self.sparse_vector_indexes.get_mut(&key) {
                            index.roll_back_doc(&doc_id, prior.as_ref(), next_id);
                        }
                    }
                    None => {
                        self.sparse_vector_indexes.remove(&key);
                    }
                }
                Ok(())
            }
            UndoEntry::VectorTruncate(undo) => self.apply_undo_vector_truncate(entry_index, *undo),
            UndoEntry::FtsDocument(undo) => self.apply_undo_fts_doc(entry_index, *undo),
            UndoEntry::SyncHwm {
                producer_id,
                stream_id,
                prior,
                written,
            } => {
                self.apply_undo_sync_hwm(producer_id, stream_id, prior, written);
                Ok(())
            }
            UndoEntry::NodeLabels {
                database_id,
                tid: label_tid,
                node_id,
                prior,
                interned_labels,
                created_node,
                version,
                replaced,
            } => self.apply_undo_node_labels(
                entry_index,
                NodeLabelsUndo {
                    database_id,
                    tid: label_tid,
                    node_id,
                    prior,
                    interned_labels,
                    created_node,
                    version,
                    replaced,
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "rollback_tests.rs"]
mod tests;
