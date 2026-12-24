// SPDX-License-Identifier: BUSL-1.1

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::spatial_refine::{
    SpatialHit, apply_predicate, extract_geometry, hit_rows, mixed_srid_error, project_doc,
};
use crate::data::executor::handlers::transaction::overlay::SpatialOverlayMergeParams;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::SpatialPredicate;
use nodedb_spatial::Metric;
use nodedb_types::SurrogateBitmap;

use super::cut_rows::SpatialRowRead;
use super::prefilter::prefilter_admits;
use crate::data::executor::handlers::search_cut::SearchCut;

/// Parameters for [`CoreLoop::spatial_full_scan`].
pub(super) struct SpatialFullScanParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub predicate: &'a SpatialPredicate,
    pub query_geom: &'a nodedb_types::geometry::SridGeometry,
    pub distance_meters: f64,
    pub limit: usize,
    pub projection: &'a [String],
    pub attr_filters: &'a [ScanFilter],
    pub rls_filters: &'a [ScanFilter],
    pub prefilter: Option<&'a SurrogateBitmap>,
    /// The system time the scan reads at.
    pub cut: SearchCut,
}

impl CoreLoop {
    /// Full scan when no R-tree exists for the field. Each row is read at
    /// the scan's cut.
    pub(super) fn spatial_full_scan(&self, params: SpatialFullScanParams<'_>) -> Response {
        let crs = self.crs_context();
        let SpatialFullScanParams {
            task,
            tid,
            collection,
            field,
            predicate,
            query_geom,
            distance_meters,
            limit,
            projection,
            attr_filters,
            rls_filters,
            prefilter,
            cut,
        } = params;
        debug!(core = self.core_id, %collection, "spatial full scan (no R-tree index yet)");
        let metric = match Metric::resolve(&crs, query_geom.srid) {
            Ok(metric) => metric,
            Err(e) => return self.response_error(task, crate::Error::from(e)),
        };

        let deadline = DeadlineCheck::for_task(task);

        let database_id = task.request.database_id.as_u64();
        // The issuing transaction's staged writes merge into a current read
        // and a read at its own snapshot.
        let overlay_txn = task.request.txn_id.filter(|_| cut.merge_overlay);
        // A KV read folds them in itself, by user key.
        let key_value = self.spatial_reads_kv(database_id, tid, collection, overlay_txn);

        // The predicate is evaluated after the read, so the read cannot stop
        // at a multiple of the limit: a match past that prefix would be
        // silently missed. Every row is read under the scan byte budget, and
        // a collection past it fails loudly.
        let entries = match self.spatial_scan_rows(SpatialRowRead {
            database_id,
            tid,
            collection,
            budget_bytes: self.effective_scan_budget_bytes(),
            at: cut.at,
            overlay_txn,
            deadline: &deadline,
        }) {
            Ok(e) => e,
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        };

        let identity_column = self.identity_column(database_id, tid, collection);
        let coll_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        // The scan stops at the LIMIT only when no staged row merges into its
        // result.
        let merge_txn = overlay_txn.filter(|_| !key_value);
        let stop_at = if self.overlay_stages_collection(merge_txn, &coll_key) {
            usize::MAX
        } else {
            limit
        };
        let mut results = Vec::new();
        for row in entries {
            if deadline.expired() {
                return self.response_error(task, ErrorCode::DeadlineExceeded);
            }
            if results.len() >= stop_at {
                break;
            }

            // Prefilter: skip non-members before geometry evaluation.
            if let Some(bitmap) = prefilter
                && !prefilter_admits(bitmap, row.surrogate)
            {
                continue;
            }

            // A row skipped here silently drops out of the spatial result set,
            // which reads as "no row matched the geometry" rather than "a row
            // could not be read".
            let doc = match doc_format::decode_document_value(&row.body) {
                Ok(d) => d,
                Err(e) => return self.response_error(task, e),
            };

            // Evaluate RLS fail-closed BEFORE geometry extraction, spatial
            // predicates, and attr_filters so hidden rows cannot leak via errors.
            if !ScanFilter::rls_admits_value(rls_filters, &doc, &crs) {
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

            match ScanFilter::all_match_value(attr_filters, &doc, &crs) {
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

        if let Some(txn_id) = merge_txn
            && let Err(e) = self.merge_overlay_into_spatial_scan(
                SpatialOverlayMergeParams {
                    txn_id,
                    coll_key: &coll_key,
                    field,
                    predicate,
                    query_geom,
                    distance_meters,
                    projection,
                    attr_filters,
                    row_level_filters: rls_filters,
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
