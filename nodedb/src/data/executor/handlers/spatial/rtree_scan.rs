// SPDX-License-Identifier: BUSL-1.1

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::columnar_read::filter::decode_rls_filters;
use crate::data::executor::handlers::spatial_refine::{
    SpatialHit, apply_predicate, extract_geometry, hit_rows, mixed_srid_error, project_doc,
    search_bbox,
};
use crate::data::executor::handlers::transaction::overlay::SpatialOverlayMergeParams;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::SpatialPredicate;
use nodedb_spatial::Metric;
use nodedb_types::SurrogateBitmap;

use super::cut_rows::CandidateRead;
use super::full_scan::SpatialFullScanParams;
use super::prefilter::prefilter_admits;
use crate::data::executor::handlers::search_cut::SearchCut;
use nodedb_spatial::CutCandidate;

/// Parameters for [`CoreLoop::execute_spatial_scan`].
pub(in crate::data::executor) struct SpatialScanParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub predicate: &'a SpatialPredicate,
    pub query_geometry: &'a nodedb_types::geometry::SridGeometry,
    pub distance_meters: f64,
    pub attribute_filters: &'a [u8],
    pub limit: usize,
    pub projection: &'a [String],
    pub rls_filters: &'a [u8],
    pub prefilter: Option<&'a SurrogateBitmap>,
    /// The system-time scope the read sees.
    pub system_time: nodedb_types::SystemTimeScope,
}

impl CoreLoop {
    /// Execute a spatial scan using the R-tree index.
    ///
    /// 1. Parse query geometry from GeoJSON bytes
    /// 2. R-tree range search for bbox candidates
    /// 3. Exact predicate refinement (extract geometry, apply ST_*)
    /// 4. Return matching documents up to limit
    pub(in crate::data::executor) fn execute_spatial_scan(
        &mut self,
        params: SpatialScanParams<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let SpatialScanParams {
            task,
            tid,
            collection,
            field,
            predicate,
            query_geometry,
            distance_meters,
            attribute_filters,
            limit,
            projection,
            rls_filters,
            prefilter,
            system_time,
        } = params;
        debug!(
            core = self.core_id,
            %collection,
            %field,
            predicate = ?predicate,
            "spatial scan"
        );

        let cut = match SearchCut::of(system_time) {
            Ok(cut) => cut,
            Err(e) => return self.response_error(task, e),
        };

        // Scan-quiesce gate.
        let _scan_guard = match self.acquire_scan_guard(task, tid, collection) {
            Ok(g) => g,
            Err(resp) => return resp,
        };

        // The query geometry was parsed and validated on the Control Plane.
        let query_geom = query_geometry;

        // 2. Deserialize attribute and RLS filters. A payload that does not
        // decode fails the scan: an unreadable predicate never admits the
        // rows it would have excluded.
        let attr_filters: Vec<ScanFilter> = if attribute_filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(attribute_filters) {
                Ok(f) => f,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("malformed spatial attribute filters: {e}"),
                        },
                    );
                }
            }
        };
        let row_level_filters: Vec<ScanFilter> = match decode_rls_filters(rls_filters) {
            Ok(f) => f,
            Err(e) => return self.response_error(task, e),
        };

        // 3. Compute the search bbox in the query SRID's space, widened by
        // the distance predicates' reach.
        let metric = match Metric::resolve(&crs, query_geom.srid) {
            Ok(metric) => metric,
            Err(e) => return self.response_error(task, crate::Error::from(e)),
        };
        let query_bbox = match query_geom.bbox(&crs) {
            Ok(bbox) => bbox,
            Err(e) => return self.response_error(task, crate::Error::from(e)),
        };
        let search_bbox = search_bbox(predicate, query_bbox, distance_meters, &metric);

        let db_id = task.request.database_id;
        let tid_id = crate::types::TenantId::new(tid);
        let spatial_key = (db_id, tid_id, collection.to_string(), field.to_string());
        let has_index = self.spatial_indexes.contains_key(&spatial_key);

        // A query in an SRID other than the index's is refused before the
        // scan. No implicit transform runs.
        if let Some(rtree) = self.spatial_indexes.get(&spatial_key)
            && !rtree.accepts_srid(query_geom.srid)
        {
            let mismatch = nodedb_spatial::SridMismatch {
                index: rtree.srid(),
                entry: query_geom.srid,
            };
            return self.response_error(task, mixed_srid_error(collection, field, mismatch));
        }
        // `limit` is the statement's LIMIT, `usize::MAX` without one. A
        // `LIMIT 0` returns no rows.
        // No R-tree: full scan with predicate post-filter.
        if !has_index {
            return self.spatial_full_scan(SpatialFullScanParams {
                task,
                tid,
                collection,
                field,
                predicate,
                query_geom,
                distance_meters,
                limit,
                projection,
                attr_filters: &attr_filters,
                rls_filters: &row_level_filters,
                prefilter,
                cut,
            });
        }

        let coll_key = (db_id, tid_id, collection.to_string());

        let rtree = match self.spatial_indexes.get(&spatial_key) {
            Some(rt) => rt,
            None => {
                return match response_codec::encode_native_rows(&[]) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                };
            }
        };

        // 4. R-tree range search → the candidates' document ids. A read at a
        // cut finds the live entries inserted at or below the cut and the
        // ended entries visible there. The reverse map keys a candidate per
        // engine: a document collection's row by its hex surrogate (see
        // `apply_point_put_spatial`), a columnar-family row by its primary
        // key (see `columnar_spatial_doc_id`).
        let doc_map_id = |entry_id: u64| {
            self.spatial_doc_map
                .get(&(
                    db_id,
                    tid_id,
                    collection.to_string(),
                    field.to_string(),
                    entry_id,
                ))
                .cloned()
        };
        let candidates: Vec<String> = match cut.at {
            None => rtree
                .search(&search_bbox)
                .into_iter()
                .filter_map(|entry| doc_map_id(entry.id))
                .collect(),
            Some(at) => rtree
                .search_at(&search_bbox, at)
                .into_iter()
                .filter_map(|candidate| match candidate {
                    CutCandidate::Live(entry_id) => doc_map_id(entry_id),
                    CutCandidate::Ended(ended) => Some(ended.document_id.clone()),
                })
                .collect(),
        };
        debug!(
            core = self.core_id,
            candidates = candidates.len(),
            "spatial R-tree candidates"
        );

        let identity_column = self.identity_column(db_id.as_u64(), tid, collection);
        let read = CandidateRead {
            database_id: db_id.as_u64(),
            tid,
            collection,
            at: cut.at,
        };
        // The scan stops at the LIMIT only when no staged row merges into its
        // result.
        let overlay_txn = task.request.txn_id.filter(|_| cut.merge_overlay);
        let stop_at = if self.overlay_stages_collection(overlay_txn, &coll_key) {
            usize::MAX
        } else {
            limit
        };

        // 5. Exact predicate refinement on each candidate's body at the
        // read's cut.
        let deadline = DeadlineCheck::for_task(task);
        let mut results = Vec::new();
        for doc_id in &candidates {
            if deadline.expired() {
                return self.response_error(task, ErrorCode::DeadlineExceeded);
            }
            if results.len() >= stop_at {
                break;
            }
            // A candidate with no version the read sees is no row of it. A
            // body that does not read fails the scan: skipped, it would read
            // as "no row matched the geometry".
            let row = match self.spatial_candidate_row(read, doc_id) {
                Ok(Some(row)) => row,
                Ok(None) => continue,
                Err(e) => return self.response_error(task, e),
            };
            // Prefilter: skip rows not in the surrogate bitmap before any
            // geometry evaluation.
            if let Some(bitmap) = prefilter
                && !prefilter_admits(bitmap, row.surrogate)
            {
                continue;
            }
            let doc = match doc_format::decode_document_value(&row.body) {
                Ok(d) => d,
                Err(e) => return self.response_error(task, e),
            };

            // Evaluate RLS fail-closed BEFORE geometry extraction, spatial
            // predicates, and attr_filters so hidden rows cannot leak via errors.
            if !ScanFilter::rls_admits_value(&row_level_filters, &doc, &crs) {
                continue;
            }

            let doc_geom = match extract_geometry(&doc, field, &crs) {
                Ok(Some(g)) => g,
                Ok(None) => continue,
                Err(e) => return self.response_error(task, crate::Error::from(e)),
            };

            match apply_predicate(predicate, query_geom, &doc_geom, distance_meters, &metric) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(mismatch) => {
                    return self
                        .response_error(task, mixed_srid_error(collection, field, mismatch));
                }
            }

            match ScanFilter::all_match_value(&attr_filters, &doc, &crs) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    return self.response_error(task, ErrorCode::from(e));
                }
            }

            results.push(SpatialHit::new(
                row.surrogate,
                row.pk,
                project_doc(&doc, row.identity.as_deref(), projection, &identity_column),
            ));
        }

        // The issuing transaction's staged writes merge into a current read
        // and a read at its own snapshot.
        if let Some(txn_id) = overlay_txn
            && let Err(e) = self.merge_overlay_into_spatial_scan(
                SpatialOverlayMergeParams {
                    txn_id,
                    coll_key: &coll_key,
                    field,
                    predicate,
                    query_geom,
                    distance_meters,
                    projection,
                    attr_filters: &attr_filters,
                    row_level_filters: &row_level_filters,
                },
                &mut results,
            )
        {
            return self.response_error(task, e);
        }
        results.truncate(limit);

        match response_codec::encode_native_rows(&hit_rows(results)) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "rtree_scan_tests.rs"]
mod tests;
