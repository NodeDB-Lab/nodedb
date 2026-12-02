// SPDX-License-Identifier: BUSL-1.1

//! Vector and full-text index removal, update maintenance, and truncate cleanup
//! for columnar collections.

use nodedb_columnar::VersionCut;
use nodedb_columnar::pk_index::RowLocation;
use nodedb_columnar::wal_record::ColumnarWalRecord;
use nodedb_types::{StorageKey, Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::{
    ColumnarEngineKey, flushed_row_surrogate,
};
use crate::data::executor::handlers::point::apply_put::VectorIndexDelta;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::engine::sparse::inverted::IndexDocScope;
use crate::types::{DatabaseId, TenantId};

use super::search_index::{ColumnarSearchRow, ColumnarSearchTarget};

/// Parameters for removing one columnar row from vector and FTS indexes.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct ColumnarSearchRemove<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub surrogate: Surrogate,
    pub sys_to: i64,
}

/// Resolve the surrogate stored for a columnar row at `loc` using an already
/// borrowed engine and flushed surrogate table.
pub(in crate::data::executor) fn engine_location_surrogate(
    engine: &nodedb_columnar::MutationEngine,
    sidecars: &std::collections::HashMap<
        ColumnarEngineKey,
        nodedb_columnar::mutation::snapshot::FlushedSurrogateTable,
    >,
    key: &ColumnarEngineKey,
    loc: RowLocation,
) -> Option<Surrogate> {
    if loc.segment_id == engine.memtable_segment_id() {
        engine
            .memtable_surrogates()
            .get(loc.row_index as usize)
            .copied()
            .flatten()
    } else {
        flushed_row_surrogate(sidecars, key, loc)
    }
}

/// Extract the inserted row's `sys_from` ordinal from mutation WAL records,
/// falling back to `fallback`.
pub(in crate::data::executor) fn wal_insert_sys_from(
    records: &[ColumnarWalRecord],
    fallback: i64,
) -> i64 {
    records
        .iter()
        .find_map(|r| match r {
            ColumnarWalRecord::InsertRow { sys_from, .. } => Some(*sys_from),
            _ => None,
        })
        .unwrap_or(fallback)
}

impl CoreLoop {
    /// Maintain vector and FTS indexes for one columnar UPDATE row: remove any
    /// displaced surrogate (PK-changing overwrite) and re-index the updated
    /// surrogate's post-image.
    pub(in crate::data::executor) fn apply_columnar_update_search(
        &mut self,
        target: ColumnarSearchTarget<'_>,
        old_surrogate: Option<Surrogate>,
        displaced_surrogate: Option<Surrogate>,
        new_row: &[Value],
        sys_from: i64,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        if let Some(surrogate) = displaced_surrogate
            && Some(surrogate) != old_surrogate
        {
            self.remove_columnar_row_search(
                ColumnarSearchRemove {
                    database_id: target.database_id,
                    tid: target.tid,
                    collection: target.collection,
                    surrogate,
                    sys_to: sys_from,
                },
                undo.as_deref_mut(),
            )?;
        }
        if let Some(surrogate) = old_surrogate {
            self.index_columnar_row_search(
                target,
                &ColumnarSearchRow {
                    surrogate,
                    values: new_row.to_vec(),
                    sys_from,
                },
                undo,
            )?;
        }
        Ok(())
    }

    /// Remove one columnar row's surrogate from FTS and every vector index
    /// covering `params.collection`.
    pub(in crate::data::executor) fn remove_columnar_row_search(
        &mut self,
        params: ColumnarSearchRemove<'_>,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        let ColumnarSearchRemove {
            database_id,
            tid,
            collection,
            surrogate,
            sys_to,
        } = params;
        if surrogate == Surrogate::ZERO {
            return Ok(());
        }

        if self.removal_touches_text(database_id, tid, collection) {
            if let Some(log) = undo.as_deref_mut() {
                log.extend(self.capture_fts_doc_undo(
                    DatabaseId::new(database_id),
                    tid,
                    collection,
                    surrogate,
                    None,
                    None,
                )?);
            }
            let txn = self.sparse.begin_write()?;
            self.inverted.remove_document_in_txn(
                &txn,
                IndexDocScope {
                    database_id,
                    tid: TenantId::new(tid),
                    collection,
                    surrogate,
                    ordinal: sys_to,
                },
            )?;
            txn.commit().map_err(|e| crate::Error::Storage {
                engine: "inverted".into(),
                detail: format!("columnar fts remove commit ({collection}): {e}"),
            })?;
        }

        let db = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);
        let prefix = format!("{collection}:");
        let mut fields: Vec<String> = self
            .vector_collections
            .keys()
            .filter_map(|(d, t, key)| {
                if *d != db || *t != tenant {
                    return None;
                }
                if key == collection {
                    Some(String::new())
                } else {
                    key.strip_prefix(&prefix).map(str::to_string)
                }
            })
            .collect();
        fields.sort_unstable();
        fields.dedup();

        let storage_key = StorageKey::for_surrogate(surrogate);
        let mut removed: Vec<VectorIndexDelta> = Vec::new();
        for field in fields {
            if let Some(delta) = self.remove_document_vector_index_field(
                database_id,
                tid,
                collection,
                &field,
                storage_key,
                sys_to,
            ) {
                removed.push(delta);
            }
        }
        removed.extend(self.end_document_multi_vectors(
            database_id,
            tid,
            collection,
            storage_key,
            sys_to,
        ));
        if !removed.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("vector", removed.len());
            if let Some(log) = undo {
                log.extend(removed.into_iter().map(VectorIndexDelta::into_delete_undo));
            }
        }
        Ok(())
    }

    /// Clear vector and FTS entries for every live surrogate of columnar
    /// collection `key` before an erasing truncate drops the rows.
    pub(in crate::data::executor) fn truncate_columnar_search(
        &mut self,
        key: &ColumnarEngineKey,
        sys_to: i64,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        let mut surrogates: Vec<Surrogate> = Vec::new();
        if let Some(engine) = self.columnar_engines.get(key) {
            for row_res in engine.scan_memtable_versions(VersionCut::Current) {
                if let Ok((_, Some(surrogate), _)) = row_res {
                    surrogates.push(surrogate);
                }
            }
            if let Some(sidecars) = self.columnar_flushed_surrogates.get(key) {
                for (seg_idx, seg_surrogates) in sidecars.iter().enumerate() {
                    let seg_id = seg_idx as u64 + 1;
                    for (row_idx, slot) in seg_surrogates.iter().enumerate() {
                        let Some(surrogate) = *slot else { continue };
                        let Ok(row_u32) = u32::try_from(row_idx) else {
                            continue;
                        };
                        if engine.row_visible(seg_id, row_u32, VersionCut::Current) {
                            surrogates.push(surrogate);
                        }
                    }
                }
            }
        }
        surrogates.sort_unstable();
        surrogates.dedup();

        let database_id = key.0.as_u64();
        let tid = key.1.as_u64();
        let collection = key.2.as_str();
        for surrogate in surrogates {
            self.remove_columnar_row_search(
                ColumnarSearchRemove {
                    database_id,
                    tid,
                    collection,
                    surrogate,
                    sys_to,
                },
                undo.as_deref_mut(),
            )?;
        }
        Ok(())
    }
}
