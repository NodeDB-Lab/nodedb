// SPDX-License-Identifier: BUSL-1.1

//! Closeness Centrality — inverse sum of shortest-path distances.
//!
//! `CC(v) = (r - 1) / sum(shortest_path(v, u))` for all reachable u,
//! where r = number of reachable nodes from v.
//!
//! Uses Wasserman-Faust normalization for disconnected graphs:
//! `CC(v) = ((r - 1) / (n - 1)) * ((r - 1) / sum(d(v, u)))`
//! This normalizes by both reachability and graph size.
//!
//! BFS from each node (unweighted). O(V * (V + E)).

use std::collections::VecDeque;

use super::params::AlgoParams;
use super::result::AlgoResultBatch;
use super::util::{cmp_desc_nan_last, sample_nodes, undirected_neighbors};
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Closeness Centrality on the CSR index.
///
/// `params.sample_size`: when `1 <= sample < n`, runs Eppstein-Wang pivot BFS
/// from `sample` deterministically sampled pivots in `O(sample * (V + E))`.
/// Otherwise computes exact Wasserman-Faust closeness over all nodes.
///
/// Returns `(node_id, centrality)` sorted by centrality descending.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::Closeness);
    }

    let mut scored: Vec<(usize, f64)> = match sample_nodes(n, params.sample_size) {
        Some(pivots) => run_sampled(csr, n, &pivots),
        None => run_exact(csr, n),
    };

    scored.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Closeness);
    for (node, centrality) in scored {
        batch.push_node_f64(csr.node_name_raw(node as u32).to_string(), centrality);
    }
    batch
}

fn wasserman_faust(dist_sum: f64, reachable: usize, n: usize) -> f64 {
    if reachable > 1 && dist_sum > 0.0 && n > 1 {
        let r = reachable as f64;
        let nm1 = (n - 1) as f64;
        ((r - 1.0) / nm1) * ((r - 1.0) / dist_sum)
    } else {
        0.0
    }
}

fn run_exact(csr: &CsrIndex, n: usize) -> Vec<(usize, f64)> {
    let mut scored = Vec::with_capacity(n);
    for v in 0..n {
        let (dist_sum, reachable) = bfs_distances(csr, v as u32, n);
        scored.push((v, wasserman_faust(dist_sum, reachable, n)));
    }
    scored
}

fn run_sampled(csr: &CsrIndex, n: usize, pivots: &[usize]) -> Vec<(usize, f64)> {
    let k = pivots.len();
    let mut dist_sum = vec![0u64; n];
    let mut reached = vec![0usize; n];
    let mut is_pivot = vec![false; n];
    let mut pivot_self_cc = vec![0.0f64; n];

    for &pivot in pivots {
        is_pivot[pivot] = true;
        let (self_sum, self_reachable) =
            bfs_from_pivot(csr, pivot as u32, n, &mut dist_sum, &mut reached);
        pivot_self_cc[pivot] = wasserman_faust(self_sum, self_reachable, n);
    }

    let mut scored = Vec::with_capacity(n);
    for v in 0..n {
        let cc = if is_pivot[v] {
            pivot_self_cc[v]
        } else if reached[v] > 0 && dist_sum[v] > 0 {
            let r = reached[v] as f64;
            (r / k as f64) * (r / dist_sum[v] as f64)
        } else {
            0.0
        };
        scored.push((v, cc));
    }
    scored
}

/// BFS from one pivot, accumulating distances into every reached node and
/// returning the pivot's own `(dist_sum, reachable_count)`.
fn bfs_from_pivot(
    csr: &CsrIndex,
    pivot: u32,
    n: usize,
    dist_sum: &mut [u64],
    reached: &mut [usize],
) -> (f64, usize) {
    let mut dist = vec![u32::MAX; n];
    dist[pivot as usize] = 0;
    let mut queue = VecDeque::new();
    queue.push_back(pivot);
    let mut self_sum = 0u64;
    let mut self_reachable = 1usize;

    while let Some(v) = queue.pop_front() {
        let d = dist[v as usize];
        for neighbor in undirected_neighbors(csr, v) {
            let ni = neighbor as usize;
            if dist[ni] == u32::MAX {
                let nd = d + 1;
                dist[ni] = nd;
                self_sum += nd as u64;
                self_reachable += 1;
                dist_sum[ni] += nd as u64;
                reached[ni] += 1;
                queue.push_back(neighbor);
            }
        }
    }

    (self_sum as f64, self_reachable)
}

/// BFS from source, return (sum of distances, count of reachable nodes including source).
fn bfs_distances(csr: &CsrIndex, source: u32, n: usize) -> (f64, usize) {
    let mut dist = vec![u32::MAX; n];
    dist[source as usize] = 0;
    let mut queue = VecDeque::new();
    queue.push_back(source);
    let mut sum = 0u64;
    let mut reachable = 1usize;

    while let Some(v) = queue.pop_front() {
        let d = dist[v as usize];
        // Undirected: both out and in edges.
        for neighbor in undirected_neighbors(csr, v) {
            let ni = neighbor as usize;
            if dist[ni] == u32::MAX {
                dist[ni] = d + 1;
                sum += dist[ni] as u64;
                reachable += 1;
                queue.push_back(neighbor);
            }
        }
    }

    (sum as f64, reachable)
}

#[cfg(test)]
#[path = "closeness_tests.rs"]
mod tests;
