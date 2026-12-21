// SPDX-License-Identifier: BUSL-1.1

//! Rebuilding the geometry R-tree entries of a restored columnar collection from
//! its restored rows.
//!
//! ## Why the checkpoint cannot leave this to the spatial checkpoint
//!
//! A `Geometry` column on a columnar collection is indexed as a live side-effect
//! of the insert: `execute_columnar_insert` calls
//! `index_columnar_geometry_columns`, which populates `CoreLoop::spatial_indexes`
//! and `spatial_doc_map`. Those two maps have their own checkpoint
//! (`spatial_checkpoint/`), and before the columnar replay floor existed they
//! also had a second, unconditional source: full WAL replay re-ran every insert
//! and therefore re-ran the indexing.
//!
//! Installing a columnar floor removes that second source. The floor suppresses
//! exactly the insert records whose geometry entries the R-tree would otherwise
//! be rebuilt from, which would leave the R-tree dependent on the spatial
//! checkpoint alone — and that checkpoint reports no LSN and logs its write
//! failures rather than propagating them. A spatial flush that failed in the
//! same cycle this one succeeded would then silently lose the R-tree entries for
//! every gated row, with the rows themselves still present: spatial predicates
//! would stop matching rows that a full scan still returns.
//!
//! Rebuilding here removes the cross-engine dependency instead of ranking the
//! two checkpoints against each other. The R-tree is a derived index over rows
//! this generation already restored, so it is reconstructible from them and does
//! not belong in the checkpoint file. It is idempotent: the shared indexing
//! helper removes a document's existing entries before inserting — the same
//! property that lets WAL redo of a document collection's `Put`s (via
//! `apply_point_put_spatial`) safely re-index document geometry over whatever a
//! restored spatial checkpoint already holds.
//!
//! ## Entry keys
//!
//! The live insert path and this rebuild key each row by its encoded primary
//! key. Every restored row holds its key columns, so the two agree. An entry
//! loaded from a spatial checkpoint or a snapshot image under any other key
//! does not survive the rebuild, so no scan meets a key it cannot resolve.
//! The entries of sparse documents are the one exception
//! (`geometry_documents.rs`).
//!
//! A snapshot install runs the same rebuild over its columnar engines.

use super::super::core_loop::CoreLoop;
use crate::bridge::envelope::PhysicalPlan;
use crate::data::executor::handlers::columnar_read::flushed_segment::SegmentBlocks;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};
use nodedb_types::RlsWriteCheck;
use nodedb_types::columnar::ColumnType;

impl CoreLoop {
    /// Re-index every `Geometry` column of a restored collection into the
    /// R-tree, from both its restored memtable rows and its restored flushed
    /// segments. Returns the number of rows fed to the indexer.
    ///
    /// A no-op — without decoding anything — for the overwhelmingly common case
    /// of a collection with no geometry column.
    ///
    /// `Err` when a restored row does not read: a segment that does not open
    /// or decode, a corrupt cell, or a corrupt memtable cell. The rebuilt
    /// R-tree would miss that row, so the restore is refused: the core does
    /// not come up, or the snapshot does not install.
    pub(in crate::data::executor) fn restore_columnar_geometry_indexes(
        &mut self,
        key: &(DatabaseId, TenantId, String),
        engine: &nodedb_columnar::MutationEngine,
        segments: &[Vec<u8>],
    ) -> crate::Result<usize> {
        let (db_id, tenant_id, collection) = key;
        let schema = engine.schema().clone();
        if !schema
            .columns
            .iter()
            .any(|c| c.column_type == ColumnType::Geometry)
        {
            return Ok(0);
        }

        // Every fallible read runs before the spatial maps change, so a
        // refused restore leaves them as the spatial checkpoint loaded them.
        let mut rows = self.restored_flushed_rows(key, engine, segments, &schema)?;
        let memtable_segment_id = engine.memtable_segment_id();
        for row_idx in 0..engine.memtable().row_count() {
            let Some(row) = engine.get_memtable_row(row_idx)? else {
                continue;
            };
            if is_current(engine, &row, memtable_segment_id, row_idx)? {
                rows.push(row);
            }
        }
        // The checkpoint key carries the stored, database-qualified name.
        let vshard = nodedb_types::CollectionKey::from_qualified_str(*db_id, collection)?.vshard();

        let qualified = nodedb_types::QualifiedCollection::from_stored(*db_id, collection.clone())?;
        let documents = self.document_geometry_entries(key)?;

        // The indexer takes documents, not positional rows: rebuild each row as
        // the `Value::Object` shape the live insert path hands it, so the two
        // agree by construction rather than by a second implementation of the
        // geometry extraction that could drift from it.
        let docs: Vec<nodedb_types::Value> = rows
            .iter()
            .map(|row| {
                let mut obj = std::collections::HashMap::with_capacity(schema.columns.len());
                for (i, col) in schema.columns.iter().enumerate() {
                    if let Some(v) = row.get(i) {
                        obj.insert(col.name.clone(), v.clone());
                    }
                }
                nodedb_types::Value::Object(obj)
            })
            .collect();

        // `wal_lsn: None` is load-bearing: this restore re-derives an index from
        // rows that are already durable, and is not itself a write. Noting an
        // LSN here would raise the core watermark during boot from a path that
        // applied no record.
        let task = Self::replay_task(
            *tenant_id,
            *db_id,
            vshard,
            PhysicalPlan::Columnar(ColumnarOp::Insert {
                collection: qualified,
                payload: Vec::new(),
                format: "msgpack".into(),
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: Vec::new(),
                surrogates: Vec::new(),
                schema_bytes: Vec::new(),
                provenance: None,
                wal_lsn: None,
                system_from: None,
                restored_versions: Vec::new(),
                // No predicate here: this restore re-derives an index from
                // rows that are already durable and admits no new write. The
                // writing identity that admitted those rows is gone.
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: Vec::new(),
            }),
            None,
        );

        // The R-tree is derived from the restored rows and nothing else. Save
        // the collection's prior entries so any fallible rebuild step leaves
        // them unchanged on error.
        let prev_indexes: Vec<_> = self
            .spatial_indexes
            .extract_if(|(d, t, c, _), _| d == db_id && t == tenant_id && c == collection)
            .collect();
        let prev_doc_map: Vec<_> = self
            .spatial_doc_map
            .extract_if(|(d, t, c, _, _), _| d == db_id && t == tenant_id && c == collection)
            .collect();

        let indexed = docs.len();
        // Boot-time rebuild: nothing to roll back, so the delta is dropped. A
        // restored row set in mixed SRIDs refuses the restore, as an
        // unreadable row does.
        // Every entry except a sparse document's is derived from the restored
        // rows alone. The prior entries leave the maps before the rebuild and
        // come back when a step of it fails. A fixed SRID outlives its rows:
        // each such index stays, emptied.
        let prev_indexes: Vec<_> = self
            .spatial_indexes
            .extract_if(|(d, t, c, _), _| d == db_id && t == tenant_id && c == collection)
            .collect();
        let prev_doc_map: Vec<_> = self
            .spatial_doc_map
            .extract_if(|(d, t, c, _, _), _| d == db_id && t == tenant_id && c == collection)
            .collect();
        for (index_key, rtree) in &prev_indexes {
            if rtree.srid_fixed() {
                self.spatial_indexes
                    .insert(index_key.clone(), rtree.emptied());
            }
        }

        let result = (|| {
            self.index_columnar_geometry_columns(&task, &schema, collection, &docs)?;
            // The engine is not installed yet, so the indexer stamps no start.
            // The history rebuild installs every start and every ended entry.
            self.restore_columnar_geometry_history(key, engine, segments)?;
            self.restore_document_geometry_entries(key, documents)
        })();
        if let Err(err) = result {
            self.spatial_indexes
                .retain(|(d, t, c, _), _| !(d == db_id && t == tenant_id && c == collection));
            self.spatial_doc_map
                .retain(|(d, t, c, _, _), _| !(d == db_id && t == tenant_id && c == collection));
            self.spatial_indexes.extend(prev_indexes);
            self.spatial_doc_map.extend(prev_doc_map);
            return Err(err);
        }
        Ok(indexed)
    }

    /// Decode the live (non-tombstoned) rows of every restored flushed segment.
    ///
    /// Mirrors `scan_flushed.rs`: segment ids are 1-based because id 0 is the
    /// memtable's virtual segment, so `segments[i]` is `segment_id i + 1`, and a
    /// row whose delete-bitmap bit is set is not a row any more.
    ///
    /// `Err` on the first segment that does not open or decode, or the first
    /// corrupt cell of a live row. The shared segment reader files the
    /// corruption report.
    fn restored_flushed_rows(
        &self,
        key: &(DatabaseId, TenantId, String),
        engine: &nodedb_columnar::MutationEngine,
        segments: &[Vec<u8>],
        schema: &nodedb_types::columnar::ColumnarSchema,
    ) -> crate::Result<Vec<Vec<nodedb_types::value::Value>>> {
        let mut out = Vec::new();
        for (seg_idx, seg_bytes) in segments.iter().enumerate() {
            let seg_id = seg_idx as u64 + 1;
            let segment = self.decode_flushed_segment(
                key,
                seg_id,
                seg_bytes,
                schema,
                SegmentBlocks::Visible {
                    engine,
                    cut: nodedb_columnar::VersionCut::Current,
                    predicates: &[],
                },
                "columnar_checkpoint_geometry_restore",
            )?;
            let delete_bm = engine.delete_bitmap(seg_id);
            for row_idx in 0..segment.row_count() {
                if !segment.holds_row(row_idx) {
                    continue;
                }
                if delete_bm.is_some_and(|bm| bm.is_deleted(row_idx as u32)) {
                    continue;
                }
                let row = segment.row(schema, row_idx)?;
                if is_current(engine, &row, seg_id, row_idx)? {
                    out.push(row);
                }
            }
        }
        Ok(out)
    }
}

/// Whether the live row at `(segment_id, row_idx)` is its key's current
/// version, the one the R-tree indexes. Every live row of a collection that
/// is not bitemporal, or has no primary key, is. In a bitemporal collection
/// only the row its key is bound to is: a superseded version and a tombstone
/// are history.
///
/// `Err` when the row's primary key does not encode.
fn is_current(
    engine: &nodedb_columnar::MutationEngine,
    row: &[nodedb_types::value::Value],
    segment_id: u64,
    row_idx: usize,
) -> crate::Result<bool> {
    if !engine.schema().is_bitemporal() || engine.pk_col_indices().is_empty() {
        return Ok(true);
    }
    let pk_bytes = engine.encode_pk_from_row(row)?;
    let bound = engine.pk_index().get(&pk_bytes).copied();
    Ok(bound.is_some_and(|loc| {
        loc.segment_id == segment_id && u32::try_from(row_idx).is_ok_and(|r| r == loc.row_index)
    }))
}

#[cfg(test)]
#[path = "geometry_restore_tests.rs"]
mod tests;
