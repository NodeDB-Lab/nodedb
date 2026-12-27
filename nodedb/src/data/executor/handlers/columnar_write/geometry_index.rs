// SPDX-License-Identifier: BUSL-1.1

//! Post-insert R-tree maintenance for `Geometry`-typed columnar columns, so
//! spatial predicates can find newly-inserted rows.

use nodedb_types::columnar::{ColumnType, ColumnarSchema};
use nodedb_types::geometry::{Srid, SridGeometry};
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_row_key::columnar_row_spatial_doc_id;
use crate::data::executor::handlers::point::apply_put::SpatialEntryId;
use crate::data::executor::spatial_key::SpatialIndexKey;
use crate::data::executor::task::ExecutionTask;

use super::geometry_remove::RemovedSpatialEntry;

/// What one geometry-index pass changed, for a transactional caller to
/// reverse: the entries it removed (a re-indexed row's prior geometry), the
/// entries it inserted, the indexes whose SRID it fixed, and the ended entries
/// it added to a tree's history.
#[derive(Default)]
pub(in crate::data::executor) struct GeometryIndexDelta {
    pub removed: Vec<RemovedSpatialEntry>,
    pub inserted: Vec<(SpatialIndexKey, u64)>,
    pub fixed: Vec<SpatialIndexKey>,
    /// Each ended entry as `(tree, entry id, end ordinal)`.
    pub ended: Vec<(SpatialIndexKey, u64, i64)>,
}

/// The indexable geometry a columnar cell holds, in every form the
/// memtable stores: a native geometry, its text (GeoJSON, EWKT, WKT, hex
/// EWKB), its WKB bytes, or a GeoJSON object. An EMPTY geometry and a value
/// of another type index nothing: the memtable refuses that type. A form
/// that does not parse, or an SRID `crs` does not define, fails, so an
/// index never misses a stored geometry.
pub(in crate::data::executor) fn cell_geometry(
    value: &Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Option<SridGeometry>> {
    match nodedb_spatial::geometry_from_value(value, nodedb_spatial::SridCheck::Resolve(crs)) {
        Ok(geom) => Ok((!geom.is_empty()).then_some(geom)),
        Err(nodedb_spatial::SpatialError::NotGeometryValue { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

impl CoreLoop {
    /// Check that every geometry cell of `ndb_rows` can join its column's
    /// R-tree. Changes nothing.
    ///
    /// An index with a fixed SRID admits only that SRID, whether or not it
    /// holds an entry. Any other index takes the SRID of the batch's first
    /// geometry, and every later geometry of the column must match it. The
    /// first refusal returns `Error::MixedSrid`.
    pub(in crate::data::executor) fn check_columnar_geometry_srids(
        &self,
        task: &ExecutionTask,
        schema: &ColumnarSchema,
        collection: &str,
        ndb_rows: &[nodedb_types::Value],
    ) -> crate::Result<()> {
        let crs = self.crs_context();
        let db_id = task.request.database_id;
        let tid = task.request.tenant_id;
        for col_def in schema
            .columns
            .iter()
            .filter(|c| c.column_type == ColumnType::Geometry)
        {
            let index_key = (db_id, tid, collection.to_string(), col_def.name.clone());
            let mut fixed: Option<Srid> = self
                .spatial_indexes
                .get(&index_key)
                .filter(|rtree| rtree.srid_fixed())
                .map(|rtree| rtree.srid());
            for row in ndb_rows {
                let Value::Object(obj) = row else {
                    continue;
                };
                let Some(cell) = obj.get(&col_def.name) else {
                    continue;
                };
                let Some(geom) = cell_geometry(cell, &crs)? else {
                    continue;
                };
                match fixed {
                    Some(srid) if srid != geom.srid => {
                        return Err(crate::Error::MixedSrid {
                            collection: collection.to_string(),
                            field: col_def.name.clone(),
                            index_srid: srid.code(),
                            row_srid: geom.srid.code(),
                        });
                    }
                    Some(_) => {}
                    None => fixed = Some(geom.srid),
                }
            }
        }
        Ok(())
    }

    /// Populate the R-tree for any `Geometry` columns on `schema`, from the
    /// rows just inserted (`ndb_rows`). Returns what it changed.
    ///
    /// Runs [`Self::check_columnar_geometry_srids`] first, so a mixed-SRID
    /// batch fails with `Error::MixedSrid` before any index changes.
    ///
    /// `schema` is threaded in from the caller rather than re-read from
    /// `columnar_engines` here: the caller already resolved it, and taking it
    /// as a parameter means there is no "engine missing" case to invent an
    /// answer for. Re-looking it up would force a silent early return on a
    /// state the caller has already ruled out, and a geometry index that
    /// silently skips maintenance drifts out of sync with its rows.
    pub(in crate::data::executor) fn index_columnar_geometry_columns(
        &mut self,
        task: &ExecutionTask,
        schema: &ColumnarSchema,
        collection: &str,
        ndb_rows: &[nodedb_types::Value],
    ) -> crate::Result<GeometryIndexDelta> {
        let mut delta = GeometryIndexDelta::default();
        let db_id = task.request.database_id;
        let tid = task.request.tenant_id;
        let geom_cols: Vec<usize> = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.column_type == ColumnType::Geometry)
            .map(|(i, _)| i)
            .collect();

        if geom_cols.is_empty() {
            return Ok(delta);
        }
        self.check_columnar_geometry_srids(task, schema, collection, ndb_rows)?;
        let crs = self.crs_context();
        for row in ndb_rows {
            let obj = match row {
                nodedb_types::Value::Object(m) => m,
                _ => continue,
            };
            let values: Vec<Value> = schema
                .columns
                .iter()
                .map(|c| obj.get(&c.name).cloned().unwrap_or(Value::Null))
                .collect();
            let doc_id = columnar_row_spatial_doc_id(schema, &values);
            // Re-indexing this doc_id (e.g. a live geometry UPDATE) must
            // REPLACE, not append: `RTree::insert` blindly pushes a new
            // entry even when one with this id already exists, so
            // without clearing first the tree would carry a stale bbox
            // alongside the fresh one and a scan would match/emit the
            // document twice. Mirrors `apply_point_put_spatial`'s use of
            // the same helper. The removed tuples are reported so a
            // transactional caller can put them back on rollback.
            // The entry starts where the row's stored version starts, and a
            // prior entry of the row's key ends there.
            let sys_from = self.columnar_row_start(&(db_id, tid, collection.to_string()), &values);
            let spatial_entry_id = SpatialEntryId::from_user_id(&doc_id);
            delta.removed.extend(self.remove_document_spatial_indexes(
                db_id.as_u64(),
                tid.as_u64(),
                collection,
                spatial_entry_id,
                sys_from,
            ));
            for &col_idx in &geom_cols {
                let col_def = &schema.columns[col_idx];
                let field_val = match obj.get(&col_def.name) {
                    Some(v) => v,
                    None => continue,
                };
                let Some(geom) = cell_geometry(field_val, &crs)? else {
                    continue;
                };
                let tree_srid = crate::engine::spatial::TreeSrid::resolve(geom.srid, &crs)?;
                let bbox = geom.bbox(&crs)?;
                let index_key = (db_id, tid, collection.to_string(), col_def.name.clone());
                let entry_id = spatial_entry_id.as_u64();
                let memory = nodedb_mem::ScopedMemory::new(
                    self.governor.clone(),
                    db_id,
                    tid,
                    nodedb_mem::EngineId::Spatial,
                );
                let rtree = self
                    .spatial_indexes
                    .entry(index_key.clone())
                    .or_insert_with(|| crate::engine::spatial::RTree::new(memory, tree_srid));
                // The batch check above admitted every SRID here, and removing
                // a re-indexed row's prior entry frees no SRID.
                rtree
                    .bind_srid(tree_srid)
                    .map_err(|m| crate::Error::MixedSrid {
                        collection: collection.to_string(),
                        field: col_def.name.clone(),
                        index_srid: m.index.code(),
                        row_srid: m.entry.code(),
                    })?;
                if !rtree.srid_fixed() {
                    delta.fixed.push(index_key.clone());
                }
                rtree.insert_at(
                    crate::engine::spatial::RTreeEntry { id: entry_id, bbox },
                    sys_from,
                );
                self.spatial_doc_map.insert(
                    (
                        db_id,
                        tid,
                        collection.to_string(),
                        col_def.name.clone(),
                        entry_id,
                    ),
                    doc_id.clone(),
                );
                delta.inserted.push((index_key, entry_id));
            }
        }
        Ok(delta)
    }

    /// The system-time ordinal the stored version of row `values` (schema
    /// order) of columnar engine `key` starts at: the version its primary key binds.
    /// [`nodedb_spatial::rtree::UNVERSIONED`] when the engine holds no such
    /// version or no stamp for it: its R-tree entry is then visible at every
    /// cut.
    fn columnar_row_start(
        &self,
        key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
        values: &[Value],
    ) -> i64 {
        let Some(engine) = self.columnar_engines.get(key) else {
            return nodedb_spatial::rtree::UNVERSIONED;
        };
        engine
            .encode_pk_from_row(values)
            .ok()
            .and_then(|pk| engine.pk_index().get(&pk).copied())
            .and_then(|loc| engine.sys_from_at(loc))
            .unwrap_or(nodedb_spatial::rtree::UNVERSIONED)
    }

    /// Record a geometry-index pass on `undo_log` so a rollback reverses
    /// it: the removed entries re-insert, the inserted entries delete, a newly
    /// fixed SRID is released, and the added ended entries leave the history.
    /// The entries are pushed removed-first, then fixed, so the reverse-order
    /// rollback deletes the fresh entries, releases the SRID, then re-inserts
    /// the prior ones.
    pub(in crate::data::executor) fn push_geometry_index_undo(
        undo_log: &mut Vec<crate::data::executor::handlers::transaction::undo::UndoEntry>,
        delta: GeometryIndexDelta,
    ) {
        use crate::data::executor::handlers::transaction::undo::UndoEntry;
        for removed in delta.removed {
            undo_log.push(removed.into_undo());
        }
        for key in delta.fixed {
            undo_log.push(UndoEntry::SpatialSridFix { key });
        }
        for (key, entry_id) in delta.inserted {
            undo_log.push(UndoEntry::SpatialInsert { key, entry_id });
        }
        for (key, entry_id, sys_to) in delta.ended {
            undo_log.push(UndoEntry::SpatialEndedInsert {
                key,
                entry_id,
                sys_to,
            });
        }
    }
}
