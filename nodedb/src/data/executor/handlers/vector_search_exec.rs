// SPDX-License-Identifier: BUSL-1.1

//! CoreLoop methods for vector search execution.

use roaring::RoaringBitmap;
use tracing::debug;

use super::scan_budget::{KEY_BYTES, RowBudget};
use super::vector_search::{
    VectorSearchParams, encode_hits_response, surrogate_bitmap_to_global_ids,
};
use super::vector_search_ann::{ResolvedAnnOptions, apply_ann_options};
use super::vector_search_window::{BodySource, SearchWindow, WindowHits};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    pub(in crate::data::executor) fn execute_vector_search(
        &mut self,
        params: VectorSearchParams<'_>,
    ) -> Response {
        let VectorSearchParams {
            task,
            tid,
            collection,
            query_vector,
            top_k,
            ef_search,
            metric,
            filter_bitmap,
            field_name,
            rls_filters,
            filters,
            inline_prefilter_plan,
            ann_options,
            skip_payload_fetch,
            payload_filters,
            system_time,
        } = params;
        let cut = match super::search_cut::SearchCut::of(system_time) {
            Ok(cut) => cut,
            Err(e) => return self.response_error(task, e),
        };
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        let has_residual_bytes = !rls_filters.is_empty() || !filters.is_empty();
        // RLS and residual WHERE require body fetch regardless of projection.
        let skip_payload_fetch = if skip_payload_fetch && has_residual_bytes {
            debug!(
                core = self.core_id,
                %collection,
                reason = "rls_or_filter",
                "skip_payload_fetch suppressed: RLS or WHERE filters present"
            );
            false
        } else {
            skip_payload_fetch
        };

        let ResolvedAnnOptions { breadth } =
            match apply_ann_options(self.core_id, collection, ef_search, ann_options) {
                Ok(resolved) => resolved,
                Err(e) => return self.response_error(task, e),
            };
        let ef_search = breadth.ef_search;

        // Materialize cross-engine prefilter sub-plan (e.g. ARRAY_SLICE
        // → surrogate bitmap) and intersect with any pre-existing
        // `filter_bitmap`. `run_bitmap_subplan` names the surrogates of the
        // sub-plan's rows.
        // A failing sub-plan fails the search: an empty bitmap would admit no
        // candidate and silently answer with zero rows.
        // This bitmap is a predicate, so ids that yield none fail the search.
        let inline_bitmap = match inline_prefilter_plan
            .map(|sub_plan| {
                crate::data::executor::dispatch::bitmap::hashjoin_inline::run_bitmap_subplan(
                    self, task, sub_plan,
                )?
                .ok_or_else(|| {
                    crate::Error::DataPlane(ErrorCode::Internal {
                        detail: "prefilter sub-plan rows name no surrogate".into(),
                    })
                })
            })
            .transpose()
        {
            Ok(bitmap) => bitmap,
            Err(e) => return self.response_error(task, e),
        };
        let effective_filter: Option<nodedb_types::SurrogateBitmap> =
            match (filter_bitmap.cloned(), inline_bitmap) {
                (Some(a), Some(b)) => Some(a.intersect(&b)),
                (Some(a), None) => Some(a),
                // An empty inline bitmap admits no candidate: the prefilter
                // matched nothing, so the search returns nothing.
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
        let filter_bitmap = effective_filter.as_ref();
        debug!(core = self.core_id, %collection, ?top_k, ef_search, "vector search");

        // Scan-quiesce gate.
        let _scan_guard = match self.acquire_scan_guard(task, tid, collection) {
            Ok(g) => g,
            Err(resp) => return resp,
        };

        let database_id = task.request.database_id.as_u64();
        // Every index type is one `VectorCollection`: an IVF-PQ collection
        // answers from its exact buffer or its trained IVF-PQ index.
        let effective_key =
            match self.resolve_vector_index_key(database_id, tid, collection, field_name) {
                Ok(key) => key,
                Err(e) => return self.response_error(task, e),
            };
        // An index with no base rows still answers a transaction's own staged
        // rows: the merge ranks them over an empty base result.
        let staged_top_k = if has_residual_bytes {
            usize::MAX
        } else {
            top_k.unwrap_or(usize::MAX)
        };
        let resolved_metric = metric.unwrap_or_else(|| {
            self.resolve_vector_index_metric(database_id, tid, collection, field_name)
        });
        let staged_only = |core: &Self, txn_id, active_metric| {
            core.search_overlay_only(
                task,
                super::transaction::overlay::VectorMergeParams {
                    txn_id,
                    database_id: task.request.database_id,
                    tid: crate::types::TenantId::new(tid),
                    collection,
                    field_name,
                    query_vector,
                    metric: active_metric,
                    top_k: staged_top_k,
                    filter_bitmap,
                    payload_filters,
                },
            )
        };
        // A historical read sees committed rows only, never staged ones.
        let overlay_txn = task.request.txn_id.filter(|_| cut.merge_overlay);
        let empty_nulls = |core: &Self| {
            let attach_body = !skip_payload_fetch || has_residual_bytes;
            super::vector_search_nulls::empty_index_null_response(
                core,
                task,
                database_id,
                tid,
                collection,
                field_name,
                top_k,
                attach_body,
                rls_filters,
                filters,
                filter_bitmap,
            )
        };
        let Some(collection_ref) = self.vector_collections.get(&effective_key) else {
            if let Some(txn_id) = overlay_txn {
                return staged_only(self, txn_id, resolved_metric);
            }
            if let Some(configured_dim) =
                self.configured_vector_dim(database_id, tid, collection, field_name, &effective_key)
            {
                if configured_dim != 0 && configured_dim != query_vector.len() {
                    return self.response_error(
                        task,
                        super::vector::dimension_mismatch(configured_dim, query_vector.len()),
                    );
                }
                return if cut.at.is_none() {
                    empty_nulls(self)
                } else {
                    super::vector_search::empty_hits_response(self, task)
                };
            }
            return self.response_error(
                task,
                ErrorCode::VectorIndexNotFound {
                    collection: collection.to_string(),
                    column: field_name.to_string(),
                },
            );
        };
        // Unconfigured document collections lazily materialize a VectorCollection
        // with HnswParams::default() (Cosine); unconfigured searches follow
        // resolve_vector_index_metric (L2).
        let effective_metric = resolved_metric;
        // The index width is fixed even while it holds no vector, so a
        // query of another width fails here too.
        if collection_ref.dim() != query_vector.len() {
            return self.response_error(
                task,
                super::vector::dimension_mismatch(collection_ref.dim(), query_vector.len()),
            );
        }
        // An index with no live node can still hold nodes a cut reads.
        if collection_ref.is_empty() && cut.at.is_none() {
            if let Some(txn_id) = overlay_txn {
                return staged_only(self, txn_id, effective_metric);
            }
            return empty_nulls(self);
        }

        // The codec is fixed when the index is created. A search hint that
        // names another codec is refused, never substituted.
        if let Some(requested) = ann_options.quantization {
            let configured = collection_ref.codec_plan().quantization();
            if requested != configured {
                return self.response_error(
                    task,
                    crate::Error::DataException {
                        detail: format!(
                            "search-time quantization '{requested:?}' does not match the index \
                             quantization '{configured:?}'; the codec is fixed when the index \
                             is created"
                        ),
                    },
                );
            }
        }
        let rls = match super::vector_search_nulls::decode_search_filters(rls_filters, "rls") {
            Ok(f) => f,
            Err(code) => return self.response_error(task, code),
        };
        let residual = match super::vector_search_nulls::decode_search_filters(filters, "residual")
        {
            Ok(f) => f,
            Err(code) => return self.response_error(task, code),
        };

        // Derive payload bitmap (node-id space) from `(field, value)`
        // equalities by intersecting per-field equality bitmaps. Returns
        // `None` when no payload filters were requested, the search reads at
        // a cut, or any filter references a field the index's bitmaps do not
        // cover.
        let payload_bm: Option<RoaringBitmap> = if payload_filters.is_empty() || cut.at.is_some() {
            None
        } else {
            super::vector_search_window::payload_filter_bitmap(collection_ref, payload_filters)
        };
        // Payload predicates no bitmap answers are evaluated against each
        // candidate's body, so a payload filter always restricts the hits.
        // The bitmaps describe live nodes only, so a search at a cut
        // evaluates every payload predicate against the bodies at the cut.
        let body_payload: Vec<nodedb_query::scan_filter::ScanFilter> =
            if payload_filters.is_empty() || payload_bm.is_some() {
                Vec::new()
            } else {
                match super::search_cut::payload_atoms_as_filters(payload_filters) {
                    Ok(filters) => filters,
                    Err(e) => return self.response_error(task, e),
                }
            };

        // A search at a cut admits each prefiltered row's node visible there.
        let cut_allow: Option<RoaringBitmap> = match (cut.at, filter_bitmap) {
            (Some(at), Some(surrogate_bm)) => {
                Some(collection_ref.nodes_at(surrogate_bm.iter(), at))
            }
            (Some(_), None) | (None, _) => None,
        };
        // A current search's candidate bitmap. A search at a cut reads
        // `cut_allow` instead.
        let combined_bm: Option<RoaringBitmap> = match (filter_bitmap, payload_bm) {
            _ if cut.at.is_some() => None,
            (Some(surrogate_bm), Some(pbm)) => {
                let mut bm = surrogate_bitmap_to_global_ids(collection_ref, surrogate_bm);
                bm &= pbm;
                Some(bm)
            }
            (Some(surrogate_bm), None) => {
                Some(surrogate_bitmap_to_global_ids(collection_ref, surrogate_bm))
            }
            (None, Some(pbm)) => Some(pbm),
            (None, None) => None,
        };

        // A filter that cannot be serialized fails the search: searching
        // without it would return rows the filter excludes.
        let bitmap_bytes = match combined_bm {
            Some(local_bm) => {
                let mut buf = Vec::with_capacity(local_bm.serialized_size());
                if let Err(e) = local_bm.serialize_into(&mut buf) {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("vector search filter bitmap serialization: {e}"),
                        },
                    );
                }
                Some(buf)
            }
            None => None,
        };

        // The residual filter runs over each attached body. The Control Plane
        // applies it again to the merged hits at the response boundary
        // (`response_translate::vector`), the security boundary. The slow path (no
        // `skip_payload_fetch`) also attaches bodies: the response translator
        // flattens their fields into the hit for column projection. The
        // pure-vector fast path fetches no body.
        let attach = !skip_payload_fetch || has_residual_bytes;
        let window_residual: std::borrow::Cow<'_, [nodedb_query::scan_filter::ScanFilter]> =
            if body_payload.is_empty() {
                std::borrow::Cow::Borrowed(&residual)
            } else {
                std::borrow::Cow::Owned(residual.iter().chain(&body_payload).cloned().collect())
            };
        // Outside a transaction the filter drops candidates here, so they
        // carry only the fields it reads. A transaction's hits keep whole
        // bodies for the Control Plane to filter after the staged merge.
        let filter_columns = (attach
            && (!rls.is_empty() || !window_residual.is_empty())
            && overlay_txn.is_none())
        .then(|| {
            let mut cols = nodedb_query::scan_filter::ScanFilter::referenced_fields(&rls);
            for col in nodedb_query::scan_filter::ScanFilter::referenced_fields(&window_residual) {
                if !cols.contains(&col) {
                    cols.push(col);
                }
            }
            cols
        });
        let search_window = SearchWindow {
            collection: collection_ref,
            query_vector,
            ef_search,
            oversample: breadth.oversample,
            metric: effective_metric,
            bitmap: bitmap_bytes.as_deref(),
            cut: cut.at.map(|at| (at, cut_allow.as_ref())),
        };
        let body_source = BodySource {
            database_id: task.request.database_id.as_u64(),
            tid,
            collection,
            attach: attach || !body_payload.is_empty(),
            at: cut.at,
            filter_columns: filter_columns.as_deref(),
        };
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        // Bounded searches widen the ANN window until `k` filtered rows pass;
        // unbounded searches (`top_k == None`) rank every eligible vector
        // exhaustively under exact distance, bypassing HNSW beam caps.
        let mut hits = match top_k {
            Some(limit) => {
                let fetch_k = super::vector_search_window::first_window(limit, has_residual_bytes);
                match self.rank_window(
                    &search_window,
                    &body_source,
                    &rls,
                    &window_residual,
                    limit,
                    fetch_k,
                ) {
                    Ok(WindowHits { hits }) => hits,
                    Err(e) => return self.response_error(task, e),
                }
            }
            None => match self.rank_all_exact(&search_window, &body_source) {
                Ok(hits) => hits,
                Err(e) => return self.response_error(task, e),
            },
        };
        // Evaluate RLS fail-closed BEFORE `body_payload`, propagating genuine
        // expression errors on RLS-visible hits.
        if !body_payload.is_empty() {
            if let Err(e) = super::vector_search_window::keep_passing(
                &mut hits,
                &rls,
                &body_payload,
                &self.crs_context(),
                None,
            ) {
                return self.response_error(task, e);
            }
            if !attach {
                for hit in &mut hits {
                    hit.body = None;
                }
            }
        }
        // Outside a transaction, enforce `rls_then_where_binary` and keep the
        // nearest `top_k` survivors. Inside a transaction, staged overlay merges
        // first (removing tombstones) and Control Plane `admit_hits` filters.
        let truncate_to = if (!rls.is_empty() || !residual.is_empty()) && overlay_txn.is_some() {
            usize::MAX
        } else if !rls.is_empty() || !residual.is_empty() {
            if let Err(e) = super::vector_search_window::keep_passing(
                &mut hits,
                &rls,
                &residual,
                &self.crs_context(),
                top_k,
            ) {
                return self.response_error(task, e);
            }
            top_k.unwrap_or(usize::MAX)
        } else {
            top_k.unwrap_or(usize::MAX)
        };
        // The hits that passed the filter carry whole bodies.
        if filter_columns.is_some() {
            hits = match hits
                .into_iter()
                .map(|hit| {
                    if deadline.expired() {
                        return Err(crate::Error::DataPlane(deadline.error_code()));
                    }
                    self.attach_body(
                        task.request.database_id.as_u64(),
                        tid,
                        collection,
                        true,
                        cut.at,
                        hit,
                    )
                })
                .collect::<crate::Result<Vec<_>>>()
            {
                Ok(whole) => whole,
                Err(e) => return self.response_error(task, e),
            };
        }
        // Read-your-own-writes for vector search: fold this transaction's
        // staged vector inserts into the base HNSW/IVF result before
        // truncation, so a vector inserted earlier in the same transaction
        // is ranked in by true distance before COMMIT.
        if let Some(txn_id) = overlay_txn {
            if let Err(e) = self.merge_vector_overlay_into_search(
                super::transaction::overlay::VectorMergeParams {
                    txn_id,
                    database_id: task.request.database_id,
                    tid: crate::types::TenantId::new(tid),
                    collection,
                    field_name,
                    query_vector,
                    metric: effective_metric,
                    top_k: truncate_to,
                    filter_bitmap,
                    payload_filters,
                },
                &mut hits,
            ) {
                return self.response_error(task, e);
            }
        } else if let Some(limit) = top_k {
            hits.truncate(limit);
        }
        if cut.at.is_none()
            && overlay_txn.is_none()
            && hits.len() < top_k.unwrap_or(usize::MAX)
            && let Err(e) = self.append_null_vector_hits(
                super::vector_search_nulls::NullVectorAppend {
                    database_id,
                    tid,
                    collection,
                    field_name,
                    top_k,
                    attach_body: attach,
                    rls: &rls,
                    residual: &residual,
                    filter_bitmap,
                    deadline: &deadline,
                },
                &mut hits,
            )
        {
            return self.response_error(task, e);
        }
        if top_k.is_none() {
            let mut budget = RowBudget::new(self.effective_scan_budget_bytes());
            for hit in &hits {
                if deadline.expired() {
                    return self.response_error(task, deadline.error_code());
                }
                let bytes = hit
                    .body
                    .as_ref()
                    .map_or(0, Vec::len)
                    .saturating_add(KEY_BYTES);
                if let Err(e) = budget.charge(bytes) {
                    return self.response_error(task, e);
                }
            }
        }
        if let Some(ref m) = self.metrics {
            m.record_vector_search(0);
            m.record_query_by_engine("vector");
        }
        encode_hits_response(self, task, &hits)
    }

    /// Answer a search from the transaction's staged rows alone, for a
    /// collection whose index holds no base row yet.
    fn search_overlay_only(
        &self,
        task: &ExecutionTask,
        params: super::transaction::overlay::VectorMergeParams<'_>,
    ) -> Response {
        let mut hits: Vec<super::super::response_codec::VectorSearchHit> = Vec::new();
        if let Err(e) = self.merge_vector_overlay_into_search(params, &mut hits) {
            return self.response_error(task, e);
        }
        if let Some(ref m) = self.metrics {
            m.record_vector_search(0);
            m.record_query_by_engine("vector");
        }
        encode_hits_response(self, task, &hits)
    }
}
