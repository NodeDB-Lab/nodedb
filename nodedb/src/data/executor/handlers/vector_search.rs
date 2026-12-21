// SPDX-License-Identifier: BUSL-1.1

//! Vector search parameter types and shared helper functions.
//!
//! DP emits each hit's `id` as its `HybridFusionKey`: `Bound` when the local
//! HNSW node resolves to a surrogate, `Headless` otherwise. `doc_id` is
//! always `None` from DP; the Control Plane fills it via the catalog
//! at the response boundary.

use roaring::RoaringBitmap;
use tracing::warn;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::distance::DistanceMetric;

/// Build a search hit from raw search result data. `id` is the
/// `HybridFusionKey` the local HNSW node resolves to: `Bound` to its
/// surrogate's storage key when present, else `Headless` (so headless rows
/// still round-trip).
pub(super) fn build_search_hit(
    collection: Option<&VectorCollection>,
    local_id: u32,
    distance: f32,
) -> super::super::response_codec::VectorSearchHit {
    super::super::response_codec::VectorSearchHit {
        id: vector_leg_key(collection, local_id),
        distance,
        doc_id: None,
        body: None,
    }
}

/// The RRF-fusion key of one vector-search leg hit.
///
/// A hit whose local HNSW id resolves to a bound surrogate fuses under that
/// surrogate's storage key, the key space the text and graph legs use. A
/// headless hit (no surrogate binding) is `HybridFusionKey::Headless`: it
/// fuses with nothing, so a local id is never misread as a global surrogate.
/// Shared by the autocommit hybrid / triple handlers and the
/// transaction-overlay splice so both paths derive identical keys.
pub(super) fn vector_leg_key(
    collection: Option<&VectorCollection>,
    local_id: u32,
) -> super::hybrid_key::HybridFusionKey {
    collection
        .and_then(|c| c.get_surrogate(local_id))
        .map(super::hybrid_key::HybridFusionKey::for_surrogate)
        .unwrap_or(super::hybrid_key::HybridFusionKey::Headless(local_id))
}

/// Translate a `SurrogateBitmap` (keyed by global surrogate IDs) into a
/// `RoaringBitmap` keyed by the collection's global vector IDs.
///
/// The HNSW search layer checks candidate eligibility by testing whether
/// `(local_node_id + segment_base_id)` is present in the bitmap. Global
/// vector IDs are the collection's own monotonic counter, distinct from
/// surrogate IDs allocated by the Control Plane. Using surrogate IDs
/// directly would silently pass or reject wrong nodes.
///
/// Surrogates without a recorded local mapping (e.g. headless inserts) are
/// omitted from the result bitmap — they would never match anyway.
pub(super) fn surrogate_bitmap_to_global_ids(
    collection: &VectorCollection,
    surrogate_bm: &nodedb_types::SurrogateBitmap,
) -> RoaringBitmap {
    let mut local_bm = RoaringBitmap::new();
    for surrogate in surrogate_bm.iter() {
        if let Some(&global_id) = collection.surrogate_to_local.get(&surrogate) {
            local_bm.insert(global_id);
        }
    }
    local_bm
}

/// Search one vector leg of a fused query (hybrid, triple): the whole index,
/// or only the rows whose surrogates are in `filter_bitmap`. `at` is the
/// system-time ordinal a read at a cut ranks the nodes visible at; `None`
/// ranks the live nodes.
///
/// The surrogate filter is translated to the index's node ids before the
/// search. A query of the wrong width is the caller's data error (`22000`)
/// even on an empty index. A filter that cannot be serialized fails the
/// search: searching without it would return rows it excludes.
pub(super) fn search_vector_leg(
    index: &VectorCollection,
    query_vector: &[f32],
    fetch_k: usize,
    ef: usize,
    filter_bitmap: Option<&nodedb_types::SurrogateBitmap>,
    at: Option<i64>,
) -> Result<Vec<crate::engine::vector::hnsw::SearchResult>, ErrorCode> {
    if index.dim() != query_vector.len() {
        return Err(super::vector::dimension_mismatch(
            index.dim(),
            query_vector.len(),
        ));
    }
    if let Some(at) = at {
        let allow = filter_bitmap.map(|bm| index.nodes_at(bm.iter(), at));
        return index
            .search_at(
                query_vector,
                fetch_k,
                ef,
                index.params().metric,
                allow.as_ref(),
                at,
            )
            .map_err(|e| ErrorCode::from(crate::Error::from(e)));
    }
    if index.is_empty() {
        return Ok(Vec::new());
    }
    let searched = match filter_bitmap {
        Some(surrogate_bm) => {
            let local_bm = surrogate_bitmap_to_global_ids(index, surrogate_bm);
            let mut buf = Vec::with_capacity(local_bm.serialized_size());
            local_bm
                .serialize_into(&mut buf)
                .map_err(|e| ErrorCode::Internal {
                    detail: format!("vector search filter bitmap serialization: {e}"),
                })?;
            index.search_with_bitmap_bytes(query_vector, fetch_k, ef, &buf)
        }
        None => index.search(query_vector, fetch_k, ef),
    };
    searched.map_err(|e| ErrorCode::from(crate::Error::from(e)))
}

/// Encode search hits and return response.
pub(super) fn encode_hits_response(
    core: &CoreLoop,
    task: &ExecutionTask,
    hits: &Vec<super::super::response_codec::VectorSearchHit>,
) -> Response {
    match super::super::response_codec::encode(hits) {
        Ok(payload) => core.response_with_payload(task, payload),
        Err(e) => {
            warn!(core = core.core_id, error = %e, "vector search serialization failed");
            core.response_error(task, ErrorCode::from(e))
        }
    }
}

/// The response for a search with no candidates: an empty msgpack hit array,
/// the same shape a search with hits encodes.
pub(super) fn empty_hits_response(core: &CoreLoop, task: &ExecutionTask) -> Response {
    encode_hits_response(core, task, &Vec::new())
}

/// Parameters for vector search.
pub(in crate::data::executor) struct VectorSearchParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub query_vector: &'a [f32],
    pub top_k: Option<usize>,
    pub ef_search: usize,
    /// Optional per-query distance metric override. When `None`, the Data
    /// Plane resolves the metric configured on the target vector index.
    pub metric: Option<DistanceMetric>,
    pub filter_bitmap: Option<&'a nodedb_types::SurrogateBitmap>,
    pub field_name: &'a str,
    /// RLS / permission-tree post-candidate filters (`Vec<ScanFilter>` msgpack).
    /// Evaluated fail-closed before `filters`.
    pub rls_filters: &'a [u8],
    /// Residual user `WHERE` filters (`Vec<ScanFilter>` msgpack).
    pub filters: &'a [u8],
    /// Cross-engine prefilter sub-plan: when `Some`, executed locally and
    /// its output rows materialized into a `SurrogateBitmap` that is
    /// intersected with `filter_bitmap` before HNSW search.
    pub inline_prefilter_plan: Option<&'a crate::bridge::envelope::PhysicalPlan>,
    /// ANN tuning knobs from the SQL caller.
    pub ann_options: &'a nodedb_types::VectorAnnOptions,
    /// Projection fast-path: when `true` and RLS is inactive, skip document
    /// body fetch and return only `{id, distance}` per hit.
    pub skip_payload_fetch: bool,
    /// Payload bitmap pre-filter atoms (Eq / In / Range) for vector-primary
    /// collections. The handler ANDs all atoms and intersects the resulting
    /// bitmap with the HNSW candidate set before walking. Empty = no
    /// payload pre-filter.
    pub payload_filters: &'a [nodedb_types::PayloadAtom],
    /// The system time the search reads at.
    pub system_time: nodedb_types::SystemTimeScope,
}

/// Parameters for multi-vector search (all named fields, RRF fusion).
pub(in crate::data::executor) struct VectorMultiSearchParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub query_vector: &'a [f32],
    pub top_k: usize,
    pub ef_search: usize,
    pub filter_bitmap: Option<&'a nodedb_types::SurrogateBitmap>,
    /// RLS post-candidate filters (evaluated fail-closed before `filters`).
    pub rls_filters: &'a [u8],
    /// User `WHERE` post-candidate filters (evaluated after `rls_filters`).
    pub filters: &'a [u8],
    /// The system time every field's search reads at.
    pub system_time: nodedb_types::SystemTimeScope,
}

/// Maximum allowed ef_search value. Prevents DoS via unbounded beam width.
pub(super) const MAX_EF_SEARCH: usize = 8192;

/// Compute effective ef parameter for HNSW search.
pub(super) fn effective_ef(ef_search: usize, top_k: usize) -> usize {
    if ef_search > 0 {
        ef_search.max(top_k).min(MAX_EF_SEARCH)
    } else {
        top_k.saturating_mul(4).clamp(64, MAX_EF_SEARCH)
    }
}

#[cfg(test)]
#[path = "vector_search_tests.rs"]
mod tests;
