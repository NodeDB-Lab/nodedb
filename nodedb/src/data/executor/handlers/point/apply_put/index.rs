// SPDX-License-Identifier: BUSL-1.1

//! Spatial R-tree side-effect for `apply_point_put`: geometry-field
//! detection, per-field R-tree insert, and the reverse entry→doc map. HNSW
//! vector indexing lives in the sibling `vector` module.
//!
//! A document collection keeps its rows in the sparse store only. Its
//! scans, aggregates and joins read them there, so every document is visible
//! and every delete is honored. The R-tree is the one derived structure a
//! geometry field adds.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::columnar_write::RemovedSpatialEntry;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::engine::document::store::StorageKey;

/// One document write the spatial indexes take: the row, its incoming body,
/// and the system-time ordinal of the version it stores.
pub(in crate::data::executor) struct SpatialIndexPut<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub storage_key: StorageKey,
    pub value: &'a [u8],
    pub sys_from: i64,
}

/// Entry id of one row in a spatial R-tree: `fnv1a_hash` of the row's identity text.
///
/// A document row hashes its rendered storage key; a columnar row hashes its
/// `id` column value. The put side and the remove side both construct this
/// through the matching constructor, so they can never hash the row's
/// identity differently and silently miss each other's entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::data::executor) struct SpatialEntryId(u64);

impl SpatialEntryId {
    /// A document row: the rendered storage key.
    pub fn from_storage_key(key: StorageKey) -> Self {
        Self::from_rendered(&key.to_string())
    }

    /// A document row whose storage key is already rendered — avoids a
    /// second `to_string()` when the caller already holds the text.
    pub fn from_rendered(rendered_key: &str) -> Self {
        Self(crate::util::fnv1a_hash(rendered_key.as_bytes()))
    }

    /// A columnar row: its `id` column value.
    pub fn from_user_id(id: &str) -> Self {
        Self(crate::util::fnv1a_hash(id.as_bytes()))
    }

    pub fn as_u64(self) -> u64 {
        self.0
    }
}

impl CoreLoop {
    /// Spatial R-tree side-effect: parse geometry fields, insert into the
    /// per-field R-tree, and maintain the reverse entry→doc map.
    ///
    /// The spatial writes are in memory, so an aborted redb txn does not
    /// reverse them. Pushes onto `undo` a `SpatialDelete` for each prior entry
    /// of the document it removes, then a `SpatialInsert` for each entry it
    /// inserts. Rollback runs the log in reverse, so it removes the new
    /// entries before it puts the prior ones back.
    ///
    /// Every geometry's SRID is checked against its field's R-tree before
    /// anything changes. A geometry in an SRID other than a non-empty
    /// index's fails the put with `Error::MixedSrid` and leaves every index
    /// untouched; the caller's abort path then drops the row write. An index
    /// that holds ended entries keeps its SRID while its live entries are
    /// gone.
    ///
    /// The prior entries end at `sys_from`, the put's system-time ordinal,
    /// and the new entries start there.
    pub(in crate::data::executor) fn apply_point_put_spatial(
        &mut self,
        put: SpatialIndexPut<'_>,
        undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<()> {
        let SpatialIndexPut {
            database_id,
            tid,
            collection,
            storage_key,
            value,
            sys_from,
        } = put;
        // Rendered once here; every reverse-map / hash use below shares it.
        let document_id = storage_key.to_string();
        let document_id = document_id.as_str();
        let spatial_entry_id = SpatialEntryId::from_rendered(document_id);
        // Spatial index: detect geometry fields. A field is a geometry when
        // it holds the native geometry (SQL `ST_Point(...)` inserts store
        // it as the msgpack geometry ext), a GeoJSON object (schemaless
        // document writes, e.g. `{"type":"Point","coordinates":[...]}`), or
        // a GeoJSON string. A geometry whose SRID is undefined fails the
        // put; any other value is no geometry.
        //
        // `value` is `apply_point_put`'s incoming body, and the invariant on
        // that function applies unchanged here: geometry is detected by walking
        // a decoded document's fields, so a body that is not one carries no
        // geometry to index. This would be wrong if
        // `value` were ever the STORED row instead — a stored geometry that
        // failed to decode would silently drop out of the R-tree while the row
        // stayed queryable, which is the desync the delete-then-insert below
        // exists to prevent.
        let crs = self.crs_context();
        let mut geometries = Vec::new();
        if let Ok(doc) = doc_format::decode_document_value(value)
            && let Some(obj) = doc.as_object()
        {
            for (field_name, field_value) in obj {
                let parsed_geom =
                    nodedb_types::geometry::SridGeometry::from_value(field_value, &crs)?;
                // An EMPTY geometry has no extent to index.
                if let Some(geom) = parsed_geom.filter(|g| !g.is_empty()) {
                    // The SRID resolves before any index changes.
                    let tree_srid = crate::engine::spatial::TreeSrid::resolve(geom.srid, &crs)?;
                    let bbox = geom.bbox(&crs)?;
                    geometries.push((field_name.clone(), geom, tree_srid, bbox));
                }
            }
        }

        let db_id = nodedb_types::DatabaseId::new(database_id);
        let tid_id = crate::types::TenantId::new(tid);
        // Check every SRID before any mutation: a refused put changes no index.
        for (field_name, geom, _, _) in &geometries {
            let spatial_key = (db_id, tid_id, collection.to_string(), field_name.clone());
            if let Some(rtree) = self.spatial_indexes.get(&spatial_key)
                && !rtree.accepts_srid(geom.srid)
            {
                return Err(crate::Error::MixedSrid {
                    collection: collection.to_string(),
                    field: field_name.clone(),
                    index_srid: rtree.srid().code(),
                    row_srid: geom.srid.code(),
                });
            }
        }

        // Re-indexing a document must REPLACE, not append: `RTree::insert`
        // blindly pushes a fresh entry even when one with this `entry_id`
        // already exists, so a live geometry UPDATE, a WAL replay, or the
        // crash-recovery rebuild would otherwise leave stale duplicate bbox
        // entries scoring alongside the new one. End any prior geometry for
        // this document first (idempotent — a no-op on a genuine first insert).
        self.remove_document_spatial_indexes_with_undo(
            database_id,
            tid,
            collection,
            spatial_entry_id,
            sys_from,
            undo,
        );
        let entry_id = spatial_entry_id.as_u64();
        for (field_name, _, tree_srid, bbox) in geometries {
            let spatial_key = (db_id, tid_id, collection.to_string(), field_name.clone());
            let memory = nodedb_mem::ScopedMemory::new(
                self.governor.clone(),
                db_id,
                tid_id,
                nodedb_mem::EngineId::Spatial,
            );
            let rtree = self
                .spatial_indexes
                .entry(spatial_key.clone())
                .or_insert_with(|| crate::engine::spatial::RTree::new(memory, tree_srid));
            // The pre-check above admitted this SRID, and the prior-entry
            // removal frees no SRID, so binding cannot refuse here.
            rtree
                .bind_srid(tree_srid)
                .map_err(|m| crate::Error::MixedSrid {
                    collection: collection.to_string(),
                    field: field_name.clone(),
                    index_srid: m.index.code(),
                    row_srid: m.entry.code(),
                })?;
            if !rtree.srid_fixed() {
                undo.push(UndoEntry::SpatialSridFix {
                    key: spatial_key.clone(),
                });
            }
            rtree.insert_at(
                crate::engine::spatial::RTreeEntry { id: entry_id, bbox },
                sys_from,
            );
            // Maintain reverse map: entry_id → document_id.
            self.spatial_doc_map.insert(
                (db_id, tid_id, collection.to_string(), field_name, entry_id),
                document_id.to_string(),
            );
            undo.push(UndoEntry::SpatialInsert {
                key: spatial_key,
                entry_id,
            });
        }
        Ok(())
    }

    /// [`Self::remove_document_spatial_indexes`], pushing a `SpatialDelete`
    /// undo entry onto `undo` for each entry it removes.
    pub(in crate::data::executor) fn remove_document_spatial_indexes_with_undo(
        &mut self,
        database_id: u64,
        tid: u64,
        collection: &str,
        entry_id: SpatialEntryId,
        sys_to: i64,
        undo: &mut Vec<UndoEntry>,
    ) {
        let removed =
            self.remove_document_spatial_indexes(database_id, tid, collection, entry_id, sys_to);
        for removed in removed {
            undo.push(removed.into_undo());
        }
    }

    /// Remove every R-tree entry (and its paired `spatial_doc_map` reverse
    /// entry) this document produced across all of the collection's per-field
    /// spatial indexes, keyed by `entry_id` — the same [`SpatialEntryId`] the
    /// insert path constructs. Shared by the PointDelete cascade (which
    /// orphans the geometry of a removed row) and `apply_point_put_spatial`
    /// (which must clear a document's prior geometry before re-inserting,
    /// since `RTree::insert` appends rather than replaces).
    ///
    /// Each removed entry ends at `sys_to`, the removing write's system-time
    /// ordinal: a read at an earlier cut still finds it (`RTree::end_at`).
    /// Returns the removed entries for a transactional caller to reverse,
    /// with each tree's SRID; empty when the document had no spatial fields.
    pub(in crate::data::executor) fn remove_document_spatial_indexes(
        &mut self,
        database_id: u64,
        tid: u64,
        collection: &str,
        entry_id: SpatialEntryId,
        sys_to: i64,
    ) -> Vec<RemovedSpatialEntry> {
        let mut spatial_deletes = Vec::new();
        let entry_id = entry_id.as_u64();
        let db_id = nodedb_types::DatabaseId::new(database_id);
        let tid_id = crate::types::TenantId::new(tid);
        let spatial_fields: Vec<String> = self
            .spatial_indexes
            .keys()
            .filter(|(d, t, c, _)| *d == db_id && *t == tid_id && c == collection)
            .map(|(_, _, _, f)| f.clone())
            .collect();
        for field in spatial_fields {
            let skey = (db_id, tid_id, collection.to_string(), field.clone());
            let doc = self.spatial_doc_map.remove(&(
                db_id,
                tid_id,
                collection.to_string(),
                field,
                entry_id,
            ));
            let Some(rtree) = self.spatial_indexes.get_mut(&skey) else {
                continue;
            };
            // An entry with no reverse-map record names no row a read can
            // resolve: it leaves without history.
            let Some(doc) = doc else {
                rtree.forget(entry_id);
                continue;
            };
            let srid = rtree.tree_srid();
            let sys_from = rtree.live_start(entry_id);
            if let Some(bbox) = rtree.end_at(entry_id, &doc, sys_to) {
                spatial_deletes.push(RemovedSpatialEntry {
                    key: skey,
                    entry_id,
                    bbox,
                    document_id: doc,
                    srid,
                    sys_from,
                    sys_to,
                });
            }
        }
        spatial_deletes
    }
}

#[cfg(test)]
#[path = "index_tests.rs"]
mod tests;
