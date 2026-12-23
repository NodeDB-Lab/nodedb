// SPDX-License-Identifier: BUSL-1.1

//! Geometry / predicate / projection helpers shared by the spatial scan
//! handler (`spatial.rs`) and the transaction overlay merge
//! (`transaction/overlay/spatial_merge.rs`).
//!
//! These are pure, storage-agnostic functions: they operate on already-decoded
//! `nodedb_types::Value` documents, so the same refinement logic applies to a
//! document-collection row (fetched from the sparse engine) and a
//! `spatial` / columnar-family row (fetched from columnar) alike.

use nodedb_physical::physical_plan::SpatialPredicate;
use nodedb_spatial::{Metric, SridMismatch};
use nodedb_types::Value;
use nodedb_types::geometry::SridGeometry;

/// Extract geometry from a document field.
///
/// Handles three storage forms:
/// - `Value::Geometry(g)` — native geometry (columnar path preserves type)
/// - `Value::String(s)` — GeoJSON string (from SQL ST_Point → serialized)
/// - `Value::Object(_)` — GeoJSON object (from schemaless doc storage)
///
/// GeoJSON keeps the SRID its `crs` member names; no member is WGS 84.
/// `Ok(None)` when the field is absent or holds no geometry. `Err` when the
/// geometry names an SRID `crs` does not define.
pub(in crate::data::executor) fn extract_geometry(
    doc: &Value,
    field: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Option<SridGeometry>, nodedb_crs::UnknownSrid> {
    match doc.get(field) {
        Some(value) => SridGeometry::from_value(value, crs),
        None => Ok(None),
    }
}

/// Apply the spatial predicate.
///
/// The stored and query geometries must share an SRID: a mismatch is
/// [`SridMismatch`] (`index` the stored SRID, `entry` the query's), which
/// the caller raises as `Error::MixedSrid` instead of skipping the row.
/// `metric` is the shared SRID's metric: `ST_DWithin` measures geodesic
/// metres on the CRS ellipsoid in a geographic CRS, and grid metres in a
/// projected one. `ST_3DDWithin` adds Z in metres. An EMPTY operand
/// matches no predicate.
pub(in crate::data::executor) fn apply_predicate(
    predicate: &SpatialPredicate,
    query: &SridGeometry,
    doc: &SridGeometry,
    distance_meters: f64,
    metric: &Metric,
) -> Result<bool, SridMismatch> {
    if query.srid != doc.srid {
        return Err(SridMismatch {
            index: doc.srid,
            entry: query.srid,
        });
    }
    let (q, d) = (query.geometry(), doc.geometry());
    Ok(match predicate {
        SpatialPredicate::DWithin => metric.dwithin(q, d, distance_meters),
        SpatialPredicate::DWithin3D => metric.dwithin_3d(query, doc, distance_meters),
        // `ST_Contains(loc, q)` asks whether the *stored* geometry contains
        // the query geometry — the geofencing shape, where `loc` is a zone
        // polygon and `q` a point. `ST_Within(loc, q)` is its converse. Both
        // pass the stored geometry in the position SQL named first.
        SpatialPredicate::Contains => crate::engine::spatial::st_contains(d, q),
        SpatialPredicate::Intersects => crate::engine::spatial::st_intersects(q, d),
        SpatialPredicate::Within => crate::engine::spatial::st_within(d, q),
    })
}

/// The `Error::MixedSrid` a spatial scan of `collection.field` raises for
/// `mismatch`.
pub(in crate::data::executor) fn mixed_srid_error(
    collection: &str,
    field: &str,
    mismatch: SridMismatch,
) -> crate::Error {
    crate::Error::MixedSrid {
        collection: collection.to_string(),
        field: field.to_string(),
        index_srid: mismatch.index.code(),
        row_srid: mismatch.entry.code(),
    }
}

/// One spatial scan result: the projected row and the identity the overlay
/// merge matches it by. The row itself names its identity by the
/// collection's identity column alone.
pub(in crate::data::executor) struct SpatialHit {
    /// The row's surrogate, `None` for a row that carries none.
    pub surrogate: Option<u32>,
    /// A columnar-family row's encoded primary key. Two such rows can carry
    /// one surrogate, so the merge matches them by this key. `None` for a
    /// document row, which its surrogate names.
    pub pk: Option<Vec<u8>>,
    pub row: Value,
}

impl SpatialHit {
    /// A hit on `row`, read under `surrogate` and, in a columnar-family
    /// collection, encoded primary key `pk`.
    pub(in crate::data::executor) fn new(
        surrogate: Option<u32>,
        pk: Option<Vec<u8>>,
        row: Value,
    ) -> Self {
        Self { surrogate, pk, row }
    }
}

/// The rows of `hits`, in order, for the response encoder.
pub(in crate::data::executor) fn hit_rows(hits: Vec<SpatialHit>) -> Vec<Value> {
    hits.into_iter().map(|hit| hit.row).collect()
}

/// Apply projection to a document, returning `nodedb_types::Value`.
///
/// The row names its identity under `identity_column`: the collection's
/// declared key, else `id`. A document that holds that column keeps its own
/// value. One that lacks it gains `storage_identity` there, a document row's
/// identity. A columnar-family row has no `storage_identity` and gains no
/// column. A declared-key row never gains an `id` beside its key.
pub(in crate::data::executor) fn project_doc(
    doc: &Value,
    storage_identity: Option<&str>,
    projection: &[String],
    identity_column: &str,
) -> Value {
    let identity = doc
        .get(identity_column)
        .cloned()
        .or_else(|| storage_identity.map(|id| Value::String(id.to_string())));
    if projection.is_empty() {
        if let Value::Object(mut map) = doc.clone() {
            if let Some(identity) = identity {
                map.entry(identity_column.to_string()).or_insert(identity);
            }
            Value::Object(map)
        } else {
            doc.clone()
        }
    } else {
        let mut map = std::collections::HashMap::new();
        if let Some(identity) = identity {
            map.insert(identity_column.to_string(), identity);
        }
        for col in projection {
            if let Some(v) = doc.get(col) {
                map.insert(col.clone(), v.clone());
            }
        }
        Value::Object(map)
    }
}

/// The R-tree search box of `predicate`: the query box, widened to cover
/// every point within `distance_meters` for the distance predicates.
pub(in crate::data::executor) fn search_bbox(
    predicate: &SpatialPredicate,
    query_bbox: nodedb_types::BoundingBox,
    distance_meters: f64,
    metric: &Metric,
) -> nodedb_types::BoundingBox {
    match predicate {
        SpatialPredicate::DWithin => metric.widen(&query_bbox, distance_meters),
        SpatialPredicate::DWithin3D => metric.widen(&query_bbox, metric.reach_3d(distance_meters)),
        SpatialPredicate::Contains | SpatialPredicate::Intersects | SpatialPredicate::Within => {
            query_bbox
        }
    }
}

#[cfg(test)]
#[path = "spatial_refine_tests.rs"]
mod tests;
