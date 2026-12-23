// SPDX-License-Identifier: BUSL-1.1

//! `ColumnarOp::Truncate`: remove every row of a columnar or spatial
//! collection.
//!
//! The mutation engine's rows, every flushed segment and its surrogate
//! sidecar, and every R-tree entry the collection's geometry columns
//! produced are moved out whole. On the autocommit path they are dropped;
//! inside a transaction batch they ride an `UndoEntry::ColumnarTruncate`,
//! so an abort reinstalls them exactly — every bitemporal version, every
//! tombstone. Segment ids stay monotonic (`MutationEngine::truncate`).
//!
//! A TRUNCATE keeps the history instead: it ends every current key at one
//! statement ordinal, raised per key, as a DELETE with no filter ends them,
//! so a read at an earlier ordinal still sees the rows. A bitemporal
//! collection closes each key with a tombstone version. A purge removes the
//! history later. Only a backup restore erases a collection whole
//! (`TruncateHistory::Erase`).
//!
//! Every columnar engine carries a primary key: the catalog schema always
//! names one, and an inferred schema synthesizes `id`
//! (`infer_schema_from_value`).

use tracing::debug;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::{
    ColumnarDeleteMode, ColumnarEngineKey,
};
use crate::data::executor::handlers::columnar_resolve::ResolveDeleteRowsParams;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::transaction::undo::{ColumnarTruncateUndo, UndoEntry};
use crate::data::executor::task::ExecutionTask;
use crate::storage::quarantine::QuarantineEngine;

/// How a truncate treats a bitemporal collection's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum TruncateHistory {
    /// End every current key stamped as a DELETE stamps (see
    /// `ColumnarDeleteMode::Close`): a bitemporal collection closes each key
    /// with a tombstone, any other collection ends each row. Every version
    /// stays as history.
    Close { system_from: Option<i64> },
    /// Erase every row and version, bitemporal or not.
    Erase,
}

impl TruncateHistory {
    /// The history mode `ColumnarOp::Truncate`'s fields name.
    pub(in crate::data::executor) fn of(erase_history: bool, system_from: Option<i64>) -> Self {
        if erase_history {
            Self::Erase
        } else {
            Self::Close { system_from }
        }
    }
}

impl CoreLoop {
    /// Handle `ColumnarOp::Truncate`. Reports the number of live rows that
    /// existed. A collection with no engine yet holds no row: reports zero.
    pub(in crate::data::executor) fn execute_columnar_truncate(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        history: TruncateHistory,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        debug!(core = self.core_id, %collection, "columnar truncate");
        let db = task.request.database_id;
        let tid = task.request.tenant_id;
        let key = (db, tid, collection.to_string());
        let mut undo_log = undo_log;
        if let TruncateHistory::Close { system_from } = history {
            return self.close_columnar_collection(task, &key, system_from, undo_log);
        }

        if !self.columnar_engines.contains_key(&key) {
            return self.truncate_response(task, 0);
        }
        let erase_ordinal = self.bitemporal_ordinal();
        if let Err(e) = self.truncate_columnar_search(&key, erase_ordinal, undo_log.as_deref_mut())
        {
            return self.response_error(task, e);
        }
        let engine = match self.columnar_engines.get_mut(&key) {
            Some(engine) => engine,
            None => return self.truncate_response(task, 0),
        };
        let truncated = engine.live_row_count();
        let rows = engine.truncate();
        let flushed_segments = self.columnar_flushed_segments.remove(&key);
        let flushed_surrogates = self.columnar_flushed_surrogates.remove(&key);
        self.release_quarantined_segments(QuarantineEngine::Columnar, &key);

        let spatial_keys: Vec<_> = self
            .spatial_indexes
            .keys()
            .filter(|(d, t, c, _)| *d == db && *t == tid && c == collection)
            .cloned()
            .collect();
        let mut spatial_indexes = Vec::with_capacity(spatial_keys.len());
        for skey in spatial_keys {
            if let Some(rtree) = self.spatial_indexes.remove(&skey) {
                // A fixed SRID outlives the erased rows.
                if rtree.srid_fixed() {
                    self.spatial_indexes.insert(skey.clone(), rtree.emptied());
                }
                spatial_indexes.push((skey, rtree));
            }
        }
        let doc_keys: Vec<_> = self
            .spatial_doc_map
            .keys()
            .filter(|(d, t, c, _, _)| *d == db && *t == tid && c == collection)
            .cloned()
            .collect();
        let mut spatial_doc_map = Vec::with_capacity(doc_keys.len());
        for dkey in doc_keys {
            if let Some(doc) = self.spatial_doc_map.remove(&dkey) {
                spatial_doc_map.push((dkey, doc));
            }
        }

        if let Some(log) = undo_log {
            log.push(UndoEntry::ColumnarTruncate(ColumnarTruncateUndo {
                collection_key: key,
                rows,
                flushed_segments,
                flushed_surrogates,
                spatial_indexes,
                spatial_doc_map,
            }));
        }

        self.checkpoint_coordinator
            .mark_dirty("columnar", truncated);
        // No wipe: columnar and spatial reads record only `Predicate` keys,
        // which the collection version bounds.
        if let Err(e) = self.note_collection_write(task, collection) {
            return self.response_error(task, e);
        }
        self.invalidate_aggregate_cache_for_collection(db.as_u64(), tid.as_u64(), collection);

        debug!(core = self.core_id, %collection, truncated, "columnar truncate complete");
        self.truncate_response(task, truncated)
    }

    /// Truncate the collection at `key` by ending every current key, as a
    /// DELETE with no filter ends them: a bitemporal key closes with a
    /// tombstone version. Every version stays as history. Reports the number
    /// of keys ended.
    fn close_columnar_collection(
        &mut self,
        task: &ExecutionTask,
        key: &ColumnarEngineKey,
        system_from: Option<i64>,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        let collection = key.2.as_str();
        let Some(schema) = self.columnar_engines.get(key).map(|e| e.schema().clone()) else {
            return self.truncate_response(task, 0);
        };
        let key_columns = match ColumnarKeyColumns::require(&schema, "TRUNCATE") {
            Ok(cols) => cols,
            Err(e) => return self.response_error(task, e),
        };
        let pks = match self.resolve_columnar_delete_rows(ResolveDeleteRowsParams {
            key,
            schema: &schema,
            key_columns: &key_columns,
            filter_predicates: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            tid: key.1.as_u64(),
            collection,
        }) {
            Ok(pks) => pks,
            Err(e) => return self.response_error(task, e),
        };
        let emit_events = self.columnar_emits_events(task, collection);
        let pre_images = if emit_events {
            let mut out = Vec::with_capacity(pks.len());
            for pk in &pks {
                match self.read_columnar_row_by_pk(key, &nodedb_columnar::pk_index::encode_pk(pk)) {
                    Ok(Some(row)) => out.push(row),
                    Ok(None) => {}
                    Err(e) => return self.response_error(task, e),
                }
            }
            out
        } else {
            Vec::new()
        };
        let mut undo_log = undo_log;
        let outcome = match self.apply_columnar_delete_pks(
            key,
            &schema,
            &pks,
            ColumnarDeleteMode::Close { system_from },
            undo_log.as_deref_mut(),
        ) {
            Ok(outcome) => outcome,
            Err(e) => return self.response_error(task, e),
        };
        let closed = outcome.affected as usize;
        if let Some(log) = undo_log {
            log.push(outcome.undo_entry(key.clone()));
        }
        self.checkpoint_coordinator.mark_dirty("columnar", closed);
        if let Err(e) = self.note_collection_write(task, collection) {
            return self.response_error(task, e);
        }
        self.invalidate_aggregate_cache_for_collection(key.0.as_u64(), key.1.as_u64(), collection);
        if closed > 0 && emit_events {
            for row in &pre_images {
                let row_id = crate::data::executor::handlers::columnar_write::columnar_row_id(
                    &schema, row, None,
                );
                self.emit_columnar_row_event(
                    task,
                    collection,
                    &schema,
                    crate::event::WriteOp::Delete,
                    row_id,
                    None,
                    Some(row),
                );
            }
        }
        debug!(core = self.core_id, %collection, closed, "versioned columnar truncate complete");
        self.truncate_response(task, closed)
    }
}

#[cfg(test)]
#[path = "columnar_truncate_tests.rs"]
mod tests;
