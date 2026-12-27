// SPDX-License-Identifier: BUSL-1.1

//! PageRank — link analysis via power iteration on the CSR index.
//!
//! Algorithm: `PR(v) = (1 - d) / N + d * sum(PR(u) / out_degree(u))` for each
//! in-neighbor u. Iterates until L1 norm of rank delta < tolerance or
//! max_iterations reached. Dangling nodes (zero out-degree) redistribute
//! their rank uniformly across all nodes.
//!
//! SIMD-accelerated hot loops:
//! - `simd_fill_f64`: broadcast base rank into next_rank vector
//! - `simd_dangling_sum`: sum ranks of dangling nodes
//! - `simd_l1_norm_delta`: L1 convergence check
//!
//! Performance target: 633K vertices / 34M edges in < 10s for 20 iterations.

use super::params::AlgoParams;
use super::progress::ProgressReporter;
use super::result::AlgoResultBatch;
use super::simd;
use super::util::cmp_desc_nan_last;
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run PageRank on the CSR index.
///
/// Returns an `AlgoResultBatch` with `(node_id, rank)` rows sorted by rank
/// descending.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::PageRank);
    }

    let damping = params.damping_factor();
    let max_iter = params.iterations(20);
    let tolerance = params.convergence_tolerance();

    let mut reporter =
        ProgressReporter::new(GraphAlgorithm::PageRank, max_iter, Some(tolerance), n);

    // Personalization distribution for Personalized PageRank (PPR). `None`
    // recovers standard PageRank with a uniform 1/n teleport. When present,
    // teleport mass and dangling-node mass both redistribute according to the
    // seed distribution instead of uniformly, biasing rank toward seed nodes.
    let personalization = build_personalization(csr, params, n);

    // Initialize ranks: from the seed distribution for PPR (already sums to
    // 1.0), uniformly otherwise.
    let mut rank = match &personalization {
        Some(p) => p.clone(),
        None => vec![1.0 / n as f64; n],
    };
    let mut next_rank = vec![0.0f64; n];

    // Precompute out-degrees and dangling mask for SIMD dangling sum.
    let out_degrees: Vec<usize> = (0..n).map(|i| csr.out_degree_raw(i as u32)).collect();
    let is_dangling: Vec<bool> = out_degrees.iter().map(|&d| d == 0).collect();

    for iter in 1..=max_iter {
        // ── SIMD: dangling node rank sum ──
        let dangling_sum = simd::simd_dangling_sum(&rank, &is_dangling);

        // Total mass to redistribute per the teleport/seed distribution:
        // the (1 - damping) teleport budget plus the damped dangling mass.
        let redistributed = (1.0 - damping) + damping * dangling_sum;

        match &personalization {
            // ── SIMD: broadcast fill next_rank with the uniform base rank ──
            None => simd::simd_fill_f64(&mut next_rank, redistributed / n as f64),
            // PPR: each node's base rank is its seed share of the redistributed
            // mass. Per-node base, so the SIMD broadcast fill does not apply.
            Some(p) => {
                for (slot, &seed) in next_rank.iter_mut().zip(p.iter()) {
                    *slot = redistributed * seed;
                }
            }
        }

        // ── Scatter: distribute rank contributions via outbound edges ──
        // This is inherently scatter (random write) — not SIMD-able per se,
        // but the fill + dangling_sum above are the dominant SIMD wins.
        for u in 0..n {
            let deg = out_degrees[u];
            if deg == 0 {
                continue;
            }
            let contrib = damping * rank[u] / deg as f64;
            for (_lid, dst) in csr.iter_out_edges_raw(u as u32) {
                next_rank[dst as usize] += contrib;
            }
        }

        // ── SIMD: L1 norm convergence check ──
        let delta = simd::simd_l1_norm_delta(&rank, &next_rank);

        // Swap rank vectors (avoids allocation).
        std::mem::swap(&mut rank, &mut next_rank);

        reporter.report_iteration(iter, Some(delta));

        if delta < tolerance {
            break;
        }
    }

    reporter.finish();

    // Build result batch sorted by rank descending.
    let mut indexed: Vec<(usize, f64)> = rank.into_iter().enumerate().collect();
    indexed.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::PageRank);
    for (node_id, r) in indexed {
        batch.push_node_f64(csr.node_name_raw(node_id as u32).to_string(), r);
    }
    batch
}

/// Build the normalized per-node seed distribution for Personalized PageRank.
///
/// Returns `None` (→ standard uniform PageRank) when no personalization vector
/// is supplied, or when none of its seed nodes exist in the graph / all seed
/// weights are non-positive or non-finite — falling back to uniform rather than
/// emitting an all-zero ranking. The returned vector is indexed by CSR node
/// ordinal and sums to 1.0.
fn build_personalization(csr: &CsrIndex, params: &AlgoParams, n: usize) -> Option<Vec<f64>> {
    let seeds = params.personalization_vector()?;
    let mut p = vec![0.0f64; n];
    let mut sum = 0.0;
    for (i, slot) in p.iter_mut().enumerate() {
        if let Some(&w) = seeds.get(csr.node_name_raw(i as u32)) {
            if !w.is_finite() || w <= 0.0 {
                continue;
            }
            *slot = w;
            sum += w;
        }
    }
    if !sum.is_finite() || sum <= 0.0 {
        return None;
    }
    for v in &mut p {
        *v /= sum;
    }
    Some(p)
}

#[cfg(test)]
#[path = "pagerank_tests.rs"]
mod tests;
