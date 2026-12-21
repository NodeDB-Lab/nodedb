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

use super::result::AlgoResultBatch;
use super::util::{cmp_desc_nan_last, undirected_neighbors};
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Closeness Centrality on the CSR index.
///
/// Returns `(node_id, centrality)` sorted by centrality descending.
/// Uses Wasserman-Faust normalization for disconnected graphs.
pub fn run(csr: &CsrIndex) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::Closeness);
    }

    let mut scored: Vec<(usize, f64)> = Vec::with_capacity(n);

    for v in 0..n {
        let (dist_sum, reachable) = bfs_distances(csr, v as u32, n);
        let cc = if reachable > 1 && dist_sum > 0.0 {
            let r = reachable as f64;
            let nm1 = (n - 1) as f64;
            // Wasserman-Faust: scale by reachability fraction.
            ((r - 1.0) / nm1) * ((r - 1.0) / dist_sum)
        } else {
            0.0
        };
        scored.push((v, cc));
    }

    scored.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Closeness);
    for (node, centrality) in scored {
        batch.push_node_f64(csr.node_name_raw(node as u32).to_string(), centrality);
    }
    batch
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
