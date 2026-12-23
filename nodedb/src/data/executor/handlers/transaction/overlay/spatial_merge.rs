// SPDX-License-Identifier: BUSL-1.1

//! Fold a transaction's staging overlay into a base spatial (R-tree /
//! full-scan) result, so an in-transaction `WHERE ST_Contains/ST_Intersects/
//! ST_Within/ST_DWithin(...)` scan observes the transaction's own
//! uncommitted spatial-row writes (read-your-own-writes).
//!
//! A columnar-family row is matched by its encoded primary key
//! ([`super::columnar_keys`]), as the columnar scan matches it: a plain SQL
//! `INSERT INTO <spatial_collection> VALUES(...)` stages through
//! `ColumnarOp::Insert`. A document row, and a sync geometry document, is
//! matched by its surrogate.
//!
//! A staged overlay body for a spatial collection can therefore be either of
//! these shapes:
//! - a **columnar row** (`Value::Array`, schema-column-ordered) — the
//!   primary case, staged by `stage_columnar_insert` for a plain SQL INSERT
//!   against a `WITH (engine='spatial')` collection;
//! - a **spatial-sync geometry document** (`Value::Object`, `{field:
//!   geometry, "id": hex}`) — staged by
//!   `transaction::stage_write::stage_spatial` for a `SpatialOp::Insert`
//!   (the Lite-sync ingest path), for parity.
//!
//! A document collection stages its stored body: a Binary Tuple for a strict
//! collection, else msgpack.
//!
//! Every shape is normalised to a full (unprojected) `nodedb_types::Value::Object`
//! before `extract_geometry` / `apply_predicate` (reused verbatim from
//! `handlers::spatial`) are run, exactly mirroring
//! [`super::columnar_merge::merge_overlay_into_columnar_scan`]'s
//! supersede / tombstone / add structure.

use std::collections::HashSet;

use nodedb_physical::physical_plan::SpatialPredicate;
use nodedb_spatial::Metric;
use nodedb_types::Surrogate;
use nodedb_types::columnar::{ColumnarSchema, StrictSchema};
use nodedb_types::geometry::SridGeometry;
use nodedb_types::value::Value;

use super::columnar_keys::{BaseRowView, StagedColumnarKeys};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format::decode_document_value;
use crate::data::executor::handlers::columnar_read::convert::row_to_value;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::spatial_refine::{
    SpatialHit, apply_predicate, extract_geometry, mixed_srid_error, project_doc,
};
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::data::executor::strict_format::binary_tuple_to_row_value;
use crate::engine::document::store::StorageKey;
use crate::types::{DatabaseId, TenantId, TxnId};

/// Inputs for [`CoreLoop::merge_overlay_into_spatial_scan`].
pub(in crate::data::executor) struct SpatialOverlayMergeParams<'a> {
    pub txn_id: TxnId,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    pub field: &'a str,
    pub predicate: &'a SpatialPredicate,
    pub query_geom: &'a SridGeometry,
    pub distance_meters: f64,
    pub projection: &'a [String],
    pub attr_filters: &'a [ScanFilter],
    pub row_level_filters: &'a [ScanFilter],
}

/// Decode a staged spatial-collection overlay body into a full (unprojected)
/// `Value::Object`, handling each staged shape (see module doc). `strict` is
/// a strict document collection's schema.
/// A `Value::Array` staged row whose collection has no known columnar
/// schema, and a body of any other shape, fail with `Codec`. A body that
/// does not decode fails with `Serialization`: the transaction staged it, so
/// it is corrupt. A computed-column projection error propagates.
pub(in crate::data::executor) fn decode_staged_spatial_row(
    body: &[u8],
    schema: Option<&ColumnarSchema>,
    strict: Option<&StrictSchema>,
) -> crate::Result<Option<Value>> {
    if let Some(doc) = strict.and_then(|strict| binary_tuple_to_row_value(body, strict)) {
        return Ok(Some(doc));
    }
    let undecodable = |e: String| crate::Error::Serialization {
        format: "msgpack".to_string(),
        detail: format!("staged spatial row does not decode: {e}"),
    };
    // A native object body keeps its field types. Any other document body
    // reads as the commit install reads it; a columnar row stages plain.
    let value = if crate::data::executor::response_codec::is_native_row(body) {
        nodedb_types::object_msgpack::decode_object(body).map_err(|e| undecodable(e.to_string()))?
    } else if schema.is_none() {
        decode_document_value(body).map_err(|e| undecodable(e.to_string()))?
    } else {
        nodedb_types::value_from_msgpack(body).map_err(|e| undecodable(e.to_string()))?
    };
    Ok(match value {
        Value::Array(row) => Some(row_to_value(
            &row,
            schema.ok_or_else(|| crate::Error::Codec {
                detail: "staged spatial array row has no columnar schema".into(),
            })?,
        )),
        obj @ Value::Object(_) => Some(obj),
        _ => {
            return Err(crate::Error::Codec {
                detail: "staged spatial row is not an object or positional row".into(),
            });
        }
    })
}

impl CoreLoop {
    /// Whether transaction `txn_id` staged anything a scan of `coll_key`
    /// merges. A staged row can remove a base row or join the result, so a
    /// scan that merges reads every match and applies its LIMIT after.
    pub(in crate::data::executor) fn overlay_stages_collection(
        &self,
        txn_id: Option<TxnId>,
        coll_key: &(DatabaseId, TenantId, String),
    ) -> bool {
        txn_id
            .and_then(|txn_id| self.txn_overlays.get(&txn_id))
            .is_some_and(|overlay| overlay.stages_collection(coll_key))
    }

    /// Merge the overlay for `params.txn_id` into `results` (base spatial
    /// scan hits, already projected via `project_doc`). No-op when the
    /// transaction has no overlay entries for this collection.
    pub(in crate::data::executor) fn merge_overlay_into_spatial_scan(
        &self,
        params: SpatialOverlayMergeParams<'_>,
        results: &mut Vec<SpatialHit>,
    ) -> crate::Result<()> {
        let crs = self.crs_context();
        let SpatialOverlayMergeParams {
            txn_id,
            coll_key,
            field,
            predicate,
            query_geom,
            distance_meters,
            projection,
            attr_filters,
            row_level_filters,
        } = params;

        let metric = Metric::resolve(&crs, query_geom.srid)?;

        // Read-your-own-writes refreshes the lease (see the reaper).
        self.touch_overlay(txn_id);
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(());
        };

        // A staged columnar-row body needs the collection's columnar schema
        // to decode its positional column order — the same schema
        // `execute_columnar_scan` / `stage_columnar_insert` use, obtained
        // via `ensure_columnar_engine_schema` at insert time, plus each column
        // the transaction added and has not committed.
        let txn_schema = self.columnar_txn_schema(coll_key, Some(txn_id))?;
        let schema = txn_schema.as_ref();
        let format = self.sparse_body_format(coll_key.0, coll_key.1, &coll_key.2);
        let strict = match &format {
            SparseBodyFormat::Strict(strict) => Some(strict),
            SparseBodyFormat::Document | SparseBodyFormat::VectorSidecar => None,
        };
        // A staged row that lacks its identity column renders a document
        // row's client identity there, never the storage key. A
        // columnar-family row gains no column.
        let storage_identity = |surrogate: u32| {
            schema.is_none().then(|| {
                StorageKey::for_surrogate(Surrogate(surrogate))
                    .to_identity()
                    .as_str()
                    .to_string()
            })
        };

        // Evaluate RLS fail-closed BEFORE geometry extraction, SRID checks,
        // and attribute filters; attr_filters errors fail the scan only on
        // RLS-visible rows.
        let row_matches = |doc: &Value| -> crate::Result<bool> {
            if !ScanFilter::rls_admits_value(row_level_filters, doc, &crs) {
                return Ok(false);
            }
            let Some(doc_geom) = extract_geometry(doc, field, &crs)? else {
                return Ok(false);
            };
            // A staged row in another SRID fails the scan, as a base row does.
            if !apply_predicate(predicate, query_geom, &doc_geom, distance_meters, &metric)
                .map_err(|m| mixed_srid_error(&coll_key.2, field, m))?
            {
                return Ok(false);
            }
            Ok(ScanFilter::all_match_value(attr_filters, doc, &crs)?)
        };

        let identity_column =
            self.identity_column(coll_key.0.as_u64(), coll_key.1.as_u64(), &coll_key.2);
        let base_visible = overlay.base_visible(coll_key);
        // A staged put is re-checked against the predicate: an update can
        // move the geometry out of the query region.
        let staged_row = |slot: u32, doc: &Value| -> crate::Result<Option<Value>> {
            if !row_matches(doc)? {
                return Ok(None);
            }
            Ok(Some(project_doc(
                doc,
                storage_identity(slot).as_deref(),
                projection,
                &identity_column,
            )))
        };

        // Slots a base row already took its place for. The addition pass
        // below skips them.
        let mut seen_slots: HashSet<u32> = HashSet::new();
        let staged_keys = schema
            .map(|schema| {
                let key_cols = ColumnarKeyColumns::require(schema, "spatial scan")?;
                StagedColumnarKeys::read(overlay, coll_key, &key_cols)
            })
            .transpose()?;

        let mut merged = Vec::with_capacity(results.len());
        for mut hit in results.drain(..) {
            let (slot, doc) =
                if let (Some(pk), Some(keys), Some(schema)) = (&hit.pk, &staged_keys, schema) {
                    match keys.view(pk) {
                        BaseRowView::Kept => {
                            merged.push(hit);
                            continue;
                        }
                        BaseRowView::Removed => continue,
                        BaseRowView::Replaced { slot, row } => (slot, row_to_value(row, schema)),
                    }
                } else {
                    // A row with no surrogate has no slot to match.
                    let staged = match hit.surrogate {
                        Some(slot) => overlay.get(coll_key, slot)?.map(|staged| (slot, staged)),
                        None => None,
                    };
                    let Some((slot, staged)) = staged else {
                        if base_visible {
                            merged.push(hit);
                        }
                        continue;
                    };
                    let Staged::Put(body) = &*staged else {
                        continue;
                    };
                    let Some(doc) = decode_staged_spatial_row(body, schema, strict)? else {
                        continue;
                    };
                    (slot, doc)
                };
            seen_slots.insert(slot);
            if let Some(row) = staged_row(slot, &doc)? {
                hit.surrogate = Some(slot);
                hit.row = row;
                merged.push(hit);
            }
        }

        // Overlay additions: the staged puts that took no base row's place,
        // appended when the staged row satisfies the scan.
        for item in overlay.iter_for_collection(coll_key) {
            let (slot, staged) = item?;
            if seen_slots.contains(&slot) {
                continue;
            }
            let Staged::Put(body) = &*staged else {
                continue;
            };
            let Some(doc) = decode_staged_spatial_row(body, schema, strict)? else {
                continue;
            };
            if let Some(row) = staged_row(slot, &doc)? {
                merged.push(SpatialHit::new(Some(slot), None, row));
            }
        }
        *results = merged;
        Ok(())
    }
}

#[cfg(test)]
#[path = "spatial_merge_tests.rs"]
mod native_tests;
