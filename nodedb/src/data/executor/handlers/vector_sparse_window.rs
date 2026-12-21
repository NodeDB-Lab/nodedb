// SPDX-License-Identifier: BUSL-1.1

//! Candidate window of a sparse vector search.
//!
//! A sparse search with a residual row filter (the statement's `WHERE`
//! conjuncts) ranks more candidates than it returns, as a dense vector search
//! does. Each candidate carries its body. The Control Plane evaluates the
//! filter over the bodies and keeps the `top_k` highest-scoring survivors.
//! The window doubles until `top_k` candidates pass the filter or the index
//! holds no further candidate, so the filter narrows the candidates before
//! the top-k cut and a matching row is never cut off by a fixed window.

use nodedb_query::scan_filter::ScanFilter;

use super::super::response_codec::VectorSearchHit;
use super::hybrid_key::HybridFusionKey;
use super::vector_search_window::passing;
use crate::engine::vector::sparse::SparseSearchResult;

/// The first window of a filtered search: room for `top_k` survivors when
/// some candidates fail the filter.
fn initial_window(top_k: usize, rls: &[ScanFilter], residual: &[ScanFilter]) -> usize {
    if rls.is_empty() && residual.is_empty() {
        top_k
    } else {
        top_k.saturating_mul(2).max(20)
    }
}

/// The hit a ranked sparse result becomes. The index keys documents by
/// their hex surrogate, so the hit `id` is that surrogate's storage key.
/// A `doc_id` that is not a hex surrogate falls back to the internal id.
pub(super) fn sparse_hit(result: &SparseSearchResult) -> VectorSearchHit {
    let id = result
        .doc_id
        .as_deref()
        .and_then(nodedb_types::StorageKey::parse)
        .map(HybridFusionKey::Bound)
        .unwrap_or(HybridFusionKey::Headless(result.internal_id));
    VectorSearchHit {
        id,
        distance: result.score,
        doc_id: None,
        body: None,
    }
}

/// Rank sparse candidates for `top_k` survivors of `residual`.
///
/// `rank(k)` returns the `k` highest-scoring candidates, best first.
/// `attach` reads a candidate's body. Every candidate carries its body, so
/// the projection can read the row's columns. Without a residual the first
/// `top_k` candidates return as they rank. With one, the window doubles
/// until `top_k` candidates pass or `rank` returns fewer than the window
/// asked for. The hits are not filtered here: the Control Plane applies the
/// filter and the cut.
pub(super) fn rank_sparse_window<R, A>(
    top_k: usize,
    rls: &[ScanFilter],
    residual: &[ScanFilter],
    crs: &nodedb_crs::CrsContext<'_>,
    rank: R,
    attach: A,
) -> crate::Result<Vec<VectorSearchHit>>
where
    R: Fn(usize) -> Vec<SparseSearchResult>,
    A: Fn(VectorSearchHit) -> crate::Result<VectorSearchHit>,
{
    let has_filter = !rls.is_empty() || !residual.is_empty();
    let mut fetch_k = initial_window(top_k, rls, residual);
    loop {
        let ranked = rank(fetch_k);
        let exhausted = ranked.len() < fetch_k;
        let hits: Vec<VectorSearchHit> = ranked
            .iter()
            .map(|result| attach(sparse_hit(result)))
            .collect::<crate::Result<_>>()?;
        if !has_filter || exhausted {
            return Ok(hits);
        }
        // Stop widening on a visible WHERE error so `keep_passing` / CP
        // `admit_hits` surfaces it after any staged tombstone merge.
        let Ok(passed) = passing(&hits, rls, residual, crs) else {
            return Ok(hits);
        };
        if passed >= top_k {
            return Ok(hits);
        }
        fetch_k = fetch_k.saturating_mul(2);
    }
}

#[cfg(test)]
#[path = "vector_sparse_window_tests.rs"]
mod tests;
