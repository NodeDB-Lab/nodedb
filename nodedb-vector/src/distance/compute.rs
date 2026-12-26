// SPDX-License-Identifier: Apache-2.0

//! Top-level distance and batch-distance computation, dispatched to SIMD.

use super::scalar::*;
use super::simd;

/// Compute distance between two vectors using the specified metric.
///
/// Dispatches to SIMD kernels (AVX-512, AVX2+FMA, NEON) where available;
/// falls back to scalar implementations on other architectures.
#[inline]
pub fn distance(a: &[f32], b: &[f32], metric: DistanceMetric) -> f32 {
    assert_eq!(
        a.len(),
        b.len(),
        "distance: length mismatch (a.len()={}, b.len()={})",
        a.len(),
        b.len()
    );
    let rt = simd::runtime();
    match metric {
        DistanceMetric::L2 => (rt.l2_squared)(a, b),
        DistanceMetric::Cosine => (rt.cosine_distance)(a, b),
        DistanceMetric::InnerProduct => (rt.neg_inner_product)(a, b),
        DistanceMetric::Manhattan => manhattan(a, b),
        DistanceMetric::Chebyshev => chebyshev(a, b),
        DistanceMetric::Hamming => hamming_f32(a, b),
        DistanceMetric::Jaccard => jaccard(a, b),
        DistanceMetric::Pearson => pearson(a, b),
        // Unknown future metric — fall back to L2.
        _ => (rt.l2_squared)(a, b),
    }
}

/// Batch distance: compute distances from `query` to each candidate.
///
/// Returns `(index, distance)` pairs sorted ascending, truncated to `top_k`.
pub fn batch_distances(
    query: &[f32],
    candidates: &[&[f32]],
    metric: DistanceMetric,
    top_k: usize,
) -> Vec<(usize, f32)> {
    let mut dists: Vec<(usize, f32)> = candidates
        .iter()
        .enumerate()
        .map(|(i, c)| (i, distance(query, c, metric)))
        .collect();

    if top_k < dists.len() {
        dists.select_nth_unstable_by(top_k, |a, b| nodedb_types::numeric_cmp::cmp_f32(a.1, b.1));
        dists.truncate(top_k);
    }
    dists.sort_unstable_by(|a, b| nodedb_types::numeric_cmp::cmp_f32(a.1, b.1));
    dists
}
