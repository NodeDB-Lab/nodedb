// SPDX-License-Identifier: BUSL-1.1

//! Harmonic Centrality — sum of inverse distances.
//!
//! `HC(v) = (1 / (n - 1)) * sum(1 / d(v, u))` for all u != v.
//! Unreachable nodes contribute 0 (d = infinity → 1/d = 0).
//!
//! Better than closeness for disconnected graphs — no normalization needed.
//! BFS from each node (unweighted). O(V * (V + E)).

use std::collections::VecDeque;

use super::params::AlgoParams;
use super::result::AlgoResultBatch;
use super::util::{cmp_desc_nan_last, sample_nodes};
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Harmonic Centrality on the CSR index.
///
/// `params.sample_size`: when `1 <= sample < n`, runs pivot BFS from `sample`
/// deterministically sampled pivots in `O(sample * (V + E))`. Otherwise
/// computes exact harmonic centrality over all nodes.
///
/// Returns `(node_id, centrality)` sorted by centrality descending.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::Harmonic);
    }

    let normalizer = if n > 1 { (n - 1) as f64 } else { 1.0 };
    let mut scored: Vec<(usize, f64)> = match sample_nodes(n, params.sample_size) {
        Some(pivots) => run_sampled(csr, n, normalizer, &pivots),
        None => run_exact(csr, n, normalizer),
    };

    scored.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Harmonic);
    for (node, centrality) in scored {
        batch.push_node_f64(csr.node_name_raw(node as u32).to_string(), centrality);
    }
    batch
}

fn run_exact(csr: &CsrIndex, n: usize, normalizer: f64) -> Vec<(usize, f64)> {
    let mut scored = Vec::with_capacity(n);
    for v in 0..n {
        let inv_sum = bfs_inverse_distances(csr, v as u32, n);
        scored.push((v, inv_sum / normalizer));
    }
    scored
}

fn run_sampled(csr: &CsrIndex, n: usize, normalizer: f64, pivots: &[usize]) -> Vec<(usize, f64)> {
    let k = pivots.len();
    let mut inv_sum = vec![0.0f64; n];
    let mut is_pivot = vec![false; n];
    let mut pivot_self_hc = vec![0.0f64; n];

    for &pivot in pivots {
        is_pivot[pivot] = true;
        let self_inv = bfs_inverse_from_pivot(csr, pivot as u32, n, &mut inv_sum);
        pivot_self_hc[pivot] = self_inv / normalizer;
    }

    let mut scored = Vec::with_capacity(n);
    for v in 0..n {
        let hc = if is_pivot[v] {
            pivot_self_hc[v]
        } else {
            inv_sum[v] / k as f64
        };
        scored.push((v, hc));
    }
    scored
}

fn bfs_inverse_from_pivot(csr: &CsrIndex, pivot: u32, n: usize, inv_sum: &mut [f64]) -> f64 {
    let mut dist = vec![u32::MAX; n];
    dist[pivot as usize] = 0;
    let mut queue = VecDeque::new();
    queue.push_back(pivot);
    let mut self_inv = 0.0f64;

    while let Some(v) = queue.pop_front() {
        let d = dist[v as usize];
        for (_, neighbor) in csr.iter_out_edges_raw(v) {
            let ni = neighbor as usize;
            if dist[ni] == u32::MAX {
                let nd = d + 1;
                dist[ni] = nd;
                let inv = 1.0 / nd as f64;
                self_inv += inv;
                inv_sum[ni] += inv;
                queue.push_back(neighbor);
            }
        }
        for (_, neighbor) in csr.iter_in_edges_raw(v) {
            let ni = neighbor as usize;
            if dist[ni] == u32::MAX {
                let nd = d + 1;
                dist[ni] = nd;
                let inv = 1.0 / nd as f64;
                self_inv += inv;
                inv_sum[ni] += inv;
                queue.push_back(neighbor);
            }
        }
    }

    self_inv
}

/// BFS from source, return sum of 1/d(source, u) for all reachable u.
fn bfs_inverse_distances(csr: &CsrIndex, source: u32, n: usize) -> f64 {
    let mut dist = vec![u32::MAX; n];
    dist[source as usize] = 0;
    let mut queue = VecDeque::new();
    queue.push_back(source);
    let mut inv_sum = 0.0f64;

    while let Some(v) = queue.pop_front() {
        let d = dist[v as usize];
        for (_, neighbor) in csr.iter_out_edges_raw(v) {
            let ni = neighbor as usize;
            if dist[ni] == u32::MAX {
                dist[ni] = d + 1;
                inv_sum += 1.0 / dist[ni] as f64;
                queue.push_back(neighbor);
            }
        }
        for (_, neighbor) in csr.iter_in_edges_raw(v) {
            let ni = neighbor as usize;
            if dist[ni] == u32::MAX {
                dist[ni] = d + 1;
                inv_sum += 1.0 / dist[ni] as f64;
                queue.push_back(neighbor);
            }
        }
    }

    inv_sum
}

#[cfg(test)]
#[path = "harmonic_tests.rs"]
mod tests;
