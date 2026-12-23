// SPDX-License-Identifier: BUSL-1.1

//! The R-tree entries of a columnar-family collection that index rows of the
//! sparse store.
//!
//! A geometry a sync client sends is stored as a sparse document and indexed
//! under that document's storage key. The columnar rows do not hold it, so a
//! rebuild from those rows carries these entries across.

use std::collections::HashMap;

use nodedb_spatial::rtree::{HistoryRows, LiveStart, TreeSrid};
use nodedb_types::StorageKey;

use super::super::core_loop::CoreLoop;
use crate::data::executor::handlers::spatial_refine::mixed_srid_error;
use crate::engine::spatial::{RTree, RTreeEntry};
use crate::types::{DatabaseId, TenantId};

/// One field's entries that index sparse documents.
pub(super) struct DocumentEntries {
    field: String,
    srid: TreeSrid,
    /// Each live entry with the storage key of its row.
    live: Vec<(RTreeEntry, String)>,
    history: HistoryRows,
}

impl CoreLoop {
    /// The entries of collection `key` whose document id is the storage key
    /// of a row the sparse store holds. An ended entry of a storage key is
    /// kept as history: its row can have no current version.
    ///
    /// `Err` when the sparse store does not read.
    pub(super) fn document_geometry_entries(
        &self,
        key: &(DatabaseId, TenantId, String),
    ) -> crate::Result<Vec<DocumentEntries>> {
        let (db_id, tenant_id, collection) = key;
        let mut fields = Vec::new();
        for ((db, tid, coll, field), rtree) in &self.spatial_indexes {
            if db != db_id || tid != tenant_id || coll != collection {
                continue;
            }
            let HistoryRows { live, mut ended } = rtree.history_rows();
            let starts: HashMap<u64, LiveStart> = live
                .into_iter()
                .map(|start| (start.entry_id, start))
                .collect();
            ended.retain(|entry| StorageKey::parse(&entry.document_id).is_some());
            let mut kept = DocumentEntries {
                field: field.clone(),
                srid: rtree.tree_srid(),
                live: Vec::new(),
                history: HistoryRows {
                    live: Vec::new(),
                    ended,
                },
            };
            for entry in rtree.entries() {
                let map_key = (*db, *tid, coll.clone(), field.clone(), entry.id);
                let Some(doc_id) = self.spatial_doc_map.get(&map_key) else {
                    continue;
                };
                let Some(storage_key) = StorageKey::parse(doc_id) else {
                    continue;
                };
                if self
                    .current_row_body(db.as_u64(), tid.as_u64(), coll, &storage_key)?
                    .is_none()
                {
                    continue;
                }
                kept.live.push((entry.clone(), doc_id.clone()));
                kept.history.live.extend(starts.get(&entry.id).copied());
            }
            if !kept.live.is_empty() || !kept.history.ended.is_empty() {
                fields.push(kept);
            }
        }
        Ok(fields)
    }

    /// Put `fields` back into the rebuilt R-trees of collection `key`.
    ///
    /// `Err` when a rebuilt R-tree holds another SRID.
    pub(super) fn restore_document_geometry_entries(
        &mut self,
        key: &(DatabaseId, TenantId, String),
        fields: Vec<DocumentEntries>,
    ) -> crate::Result<()> {
        let (db_id, tenant_id, collection) = key;
        for kept in fields {
            let memory = nodedb_mem::ScopedMemory::new(
                self.governor.clone(),
                *db_id,
                *tenant_id,
                nodedb_mem::EngineId::Spatial,
            );
            let rtree = self
                .spatial_indexes
                .entry((*db_id, *tenant_id, collection.clone(), kept.field.clone()))
                .or_insert_with(|| RTree::new(memory, kept.srid));
            rtree
                .bind_srid(kept.srid)
                .map_err(|mismatch| mixed_srid_error(collection, &kept.field, mismatch))?;
            let mut history = rtree.history_rows();
            history.live.extend(kept.history.live);
            history.ended.extend(kept.history.ended);
            for (entry, doc_id) in kept.live {
                self.spatial_doc_map.insert(
                    (
                        *db_id,
                        *tenant_id,
                        collection.clone(),
                        kept.field.clone(),
                        entry.id,
                    ),
                    doc_id,
                );
                rtree.insert(entry);
            }
            rtree.restore_history(history);
        }
        Ok(())
    }
}
