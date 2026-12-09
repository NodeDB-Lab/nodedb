// SPDX-License-Identifier: BUSL-1.1

//! Candidate window of a vector search.
//!
//! A search with a residual row filter (`rls_filters`: the statement's
//! `WHERE` conjuncts and any read policy) ranks more candidates than it
//! returns. The filter runs over the attached bodies and keeps the `top_k`
//! nearest survivors. A fixed over-fetch returns fewer than `top_k` rows
//! whenever the nearest candidates fail the filter. The window therefore
//! widens until `top_k` candidates pass the filter or the index holds no
//! further candidate, so the filter narrows the candidates before the top-k
//! cut.

use std::collections::HashMap;

use nodedb_query::scan_filter::ScanFilter;

use super::super::response_codec::VectorSearchHit;
use super::vector_search::{build_search_hit, effective_ef};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::distance::DistanceMetric;

/// Derive a local node-id candidate bitmap from payload pre-filter atoms, or
/// `None` if no indexed bitmap covers every predicate.
pub(super) fn payload_filter_bitmap(
    collection: &VectorCollection,
    payload_filters: &[nodedb_types::PayloadAtom],
) -> Option<roaring::RoaringBitmap> {
    let preds: Vec<nodedb_vector::collection::FilterPredicate> = payload_filters
        .iter()
        .map(|atom| match atom {
            nodedb_types::PayloadAtom::Eq(f, v) => nodedb_vector::collection::FilterPredicate::Eq {
                field: f.to_ascii_lowercase(),
                value: v.clone(),
            },
            nodedb_types::PayloadAtom::In(f, vs) => {
                nodedb_vector::collection::FilterPredicate::In {
                    field: f.to_ascii_lowercase(),
                    values: vs.clone(),
                }
            }
            nodedb_types::PayloadAtom::Range {
                field,
                low,
                low_inclusive,
                high,
                high_inclusive,
            } => nodedb_vector::collection::FilterPredicate::Range {
                field: field.to_ascii_lowercase(),
                low: low.clone(),
                low_inclusive: *low_inclusive,
                high: high.clone(),
                high_inclusive: *high_inclusive,
            },
            _ => nodedb_vector::collection::FilterPredicate::And(vec![]),
        })
        .collect();
    let conj = nodedb_vector::collection::FilterPredicate::And(preds);
    collection.payload.pre_filter(&conj)
}

/// One ranking request against a vector index.
pub(super) struct SearchWindow<'a> {
    pub collection: &'a VectorCollection,
    pub query_vector: &'a [f32],
    pub ef_search: usize,
    /// Rerank candidates a codec stage keeps per requested row.
    pub oversample: u8,
    pub metric: DistanceMetric,
    /// Serialized candidate bitmap in the index's node-id space. A current
    /// search reads it.
    pub bitmap: Option<&'a [u8]>,
    /// The system-time ordinal a search at a cut reads, with its candidate
    /// node ids at the cut. `None` ranks the live nodes.
    pub cut: Option<(i64, Option<&'a roaring::RoaringBitmap>)>,
}

/// Where the bodies of ranked candidates are read from.
pub(super) struct BodySource<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// Attach each candidate's body to its hit.
    pub attach: bool,
    /// The system-time ordinal the bodies are read at. `None` reads the
    /// current version.
    pub at: Option<i64>,
    /// When set, a candidate carries only these fields of its body: the ones
    /// the residual filter reads. `None` attaches whole bodies.
    pub filter_columns: Option<&'a [String]>,
}

/// The ranked hits produced by a search window.
pub(super) struct WindowHits {
    pub hits: Vec<VectorSearchHit>,
}

/// Candidates a first window asks for per wanted hit when the index scans
/// flat. A flat scan ranks every vector whatever the window, so the width
/// costs only the bodies it attaches, and one pass covers a filter that
/// passes one candidate in this many.
const FLAT_WINDOW_PER_HIT: usize = 20;

/// Candidates a first window asks for per wanted hit when a residual filter
/// runs over the bodies.
pub(super) const RESIDUAL_WINDOW_PER_HIT: usize = 2;

/// Smallest first window of a search with a residual filter.
pub(super) const MIN_RESIDUAL_WINDOW: usize = 20;

/// The first window of a search for `top_k` hits. A residual filter starts
/// it wider, and `rank_window` widens it until `top_k` candidates pass.
/// Rerank breadth is the collection's concern, so the window ignores
/// `oversample`.
pub(super) fn first_window(top_k: usize, has_residual: bool) -> usize {
    if has_residual {
        top_k
            .saturating_mul(RESIDUAL_WINDOW_PER_HIT)
            .max(MIN_RESIDUAL_WINDOW)
    } else {
        top_k
    }
}

impl CoreLoop {
    /// Attach either filter-only columns or the full row body to one search hit.
    pub(super) fn attach_hit_body(
        &self,
        bodies: &BodySource<'_>,
        hit: VectorSearchHit,
    ) -> crate::Result<VectorSearchHit> {
        match bodies.filter_columns {
            Some(columns) => self.attach_filter_body(
                bodies.database_id,
                bodies.tid,
                bodies.collection,
                columns,
                bodies.at,
                hit,
            ),
            None => self.attach_body(
                bodies.database_id,
                bodies.tid,
                bodies.collection,
                bodies.attach,
                bodies.at,
                hit,
            ),
        }
    }

    /// Rank every eligible vector under `window.metric` without HNSW beam
    /// caps (`MAX_EF_SEARCH`) or `top_k` truncation, attaching requested bodies.
    pub(super) fn rank_all_exact(
        &self,
        window: &SearchWindow<'_>,
        bodies: &BodySource<'_>,
    ) -> crate::Result<Vec<VectorSearchHit>> {
        let ranked = match (window.cut, window.bitmap) {
            (Some((at, allow)), _) => {
                window
                    .collection
                    .search_all_at(window.query_vector, window.metric, allow, at)
            }
            (None, Some(bitmap)) => window.collection.search_all_with_bitmap_bytes_and_metric(
                window.query_vector,
                bitmap,
                window.metric,
            ),
            (None, None) => window
                .collection
                .search_all_with_metric(window.query_vector, window.metric),
        }
        .map_err(crate::Error::from)?;
        let mut hits = Vec::with_capacity(ranked.len());
        for r in ranked {
            let built = build_search_hit(Some(window.collection), r.id, r.distance);
            hits.push(self.attach_hit_body(bodies, built)?);
        }
        Ok(hits)
    }

    /// Rank `fetch_k` candidates and attach their bodies.
    ///
    /// With a non-empty `residual` and no candidate bitmap, the first window
    /// is at least as wide as the search beam, since the beam ranks that many
    /// candidates whatever the window. The window then widens until `top_k`
    /// hits pass it or the index returns fewer candidates than the window
    /// asked for. A hit passes when it has a body and every filter matches
    /// that body. The next width follows the pass rate seen so far, and a hit
    /// already ranked keeps the body it was given, so a widening ranks each
    /// candidate's body once.
    pub(super) fn rank_window(
        &self,
        window: &SearchWindow<'_>,
        bodies: &BodySource<'_>,
        rls: &[ScanFilter],
        residual: &[ScanFilter],
        top_k: usize,
        mut fetch_k: usize,
    ) -> crate::Result<WindowHits> {
        // A search at a cut can read ended nodes, so every node held bounds
        // its window.
        let live = match window.cut {
            None => window.collection.live_count(),
            Some(_) => window.collection.len(),
        };
        let crs = self.crs_context();
        let has_filter = !rls.is_empty() || !residual.is_empty();
        if has_filter {
            if window.bitmap.is_none() {
                fetch_k = fetch_k.max(effective_ef(window.ef_search, fetch_k));
            }
            if window.collection.scans_flat_only() {
                fetch_k = fetch_k.max(top_k.saturating_mul(FLAT_WINDOW_PER_HIT));
            }
        }
        let mut ranked_before: HashMap<u32, VectorSearchHit> = HashMap::new();
        loop {
            let breadth = nodedb_vector::rerank::SearchBreadth {
                ef_search: effective_ef(window.ef_search, fetch_k),
                oversample: window.oversample,
            };
            let ranked = match (window.cut, window.bitmap) {
                (Some((at, allow)), _) => window.collection.search_at(
                    window.query_vector,
                    fetch_k,
                    breadth,
                    window.metric,
                    allow,
                    at,
                ),
                (None, Some(bitmap)) => window.collection.search_with_bitmap_bytes_and_metric(
                    window.query_vector,
                    fetch_k,
                    breadth,
                    bitmap,
                    window.metric,
                ),
                (None, None) => window.collection.search_with_metric(
                    window.query_vector,
                    fetch_k,
                    breadth,
                    window.metric,
                ),
            }
            .map_err(crate::Error::from)?;
            let exhausted = ranked.len() < fetch_k || fetch_k >= live;
            let mut hits = Vec::with_capacity(ranked.len());
            for r in &ranked {
                let hit = match ranked_before.remove(&r.id) {
                    Some(hit) => hit,
                    None => {
                        let built = build_search_hit(Some(window.collection), r.id, r.distance);
                        self.attach_hit_body(bodies, built)?
                    }
                };
                hits.push(hit);
            }
            if !has_filter || exhausted {
                return Ok(WindowHits { hits });
            }
            // Stop widening on a visible WHERE error so `keep_passing` (outside
            // a transaction) or CP `admit_hits` (after tombstone merge) surfaces
            // it cleanly.
            let Ok(passed) = passing(&hits, rls, residual, &crs) else {
                return Ok(WindowHits { hits });
            };
            if passed >= top_k {
                return Ok(WindowHits { hits });
            }
            fetch_k = wider_window(fetch_k, hits.len(), passed, top_k);
            ranked_before = ranked.iter().map(|r| r.id).zip(hits).collect();
        }
    }
}

/// The width of the next window: the one at which the pass rate seen so far
/// yields `top_k` hits, with half again as much headroom. A window that
/// passed nothing doubles. Growth is at most eightfold per step and always
/// at least one candidate.
fn wider_window(fetch_k: usize, ranked: usize, passed: usize, top_k: usize) -> usize {
    let grown = if passed == 0 {
        fetch_k.saturating_mul(2)
    } else {
        ranked
            .saturating_mul(top_k)
            .div_ceil(passed)
            .saturating_mul(3)
            / 2
    };
    grown
        .min(fetch_k.saturating_mul(8))
        .max(fetch_k.saturating_add(1))
}

/// Keep the hits whose body passes `rls` (fail-closed) then `residual` (`?`),
/// nearest first, optionally cut to `top_k`.
pub(super) fn keep_passing(
    hits: &mut Vec<VectorSearchHit>,
    rls: &[ScanFilter],
    residual: &[ScanFilter],
    crs: &nodedb_crs::CrsContext<'_>,
    top_k: Option<usize>,
) -> crate::Result<()> {
    let mut kept = Vec::with_capacity(hits.len());
    for hit in hits.drain(..) {
        let pass = match hit.body.as_deref() {
            Some(body) => ScanFilter::rls_then_where_binary(rls, residual, body, crs)?,
            None => false,
        };
        if pass {
            kept.push(hit);
        }
    }
    if let Some(limit) = top_k {
        kept.truncate(limit);
    }
    *hits = kept;
    Ok(())
}

/// Count hits passing `rls` (fail-closed) then `residual` (`?`). Propagates
/// `WHERE` evaluation errors on RLS-visible hits.
pub(super) fn passing(
    hits: &[VectorSearchHit],
    rls: &[ScanFilter],
    residual: &[ScanFilter],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<usize> {
    let mut count = 0usize;
    for hit in hits {
        let pass = match hit.body.as_deref() {
            Some(body) => ScanFilter::rls_then_where_binary(rls, residual, body, crs)?,
            None => false,
        };
        if pass {
            count += 1;
        }
    }
    Ok(count)
}
