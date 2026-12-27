// SPDX-License-Identifier: BUSL-1.1

//! Betweenness Centrality — Brandes' algorithm on the CSR index.
//!
//! For each source node s, run BFS from s, then accumulate dependency
//! scores on the reverse traversal. O(V * E) for unweighted graphs.
//!
//! For large graphs (> 100K nodes): approximate via random sampling of
//! source nodes (`sample_size` parameter). Sampling provides a good
//! estimate with O(sample_size * E) cost.

use std::collections::VecDeque;

use super::params::AlgoParams;
use super::result::AlgoResultBatch;
use super::util::{cmp_desc_nan_last, sample_nodes, undirected_neighbors};
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Betweenness Centrality on the CSR index.
///
/// `params.sample_size`: if set and `1 <= sample < n`, sample that many source
/// nodes (approximate). Otherwise compute exact centrality over all sources.
///
/// Returns `(node_id, centrality)` sorted by centrality descending.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::Betweenness);
    }

    let mut cb = vec![0.0f64; n];

    let (sources, scale): (Vec<usize>, f64) = match sample_nodes(n, params.sample_size) {
        Some(pivots) => {
            let scale = n as f64 / pivots.len() as f64;
            (pivots, scale)
        }
        None => ((0..n).collect(), 1.0),
    };

    // Brandes' algorithm: BFS from each source, then reverse accumulation.
    for &s in &sources {
        brandes_from_source(csr, s, n, &mut cb);
    }

    // Scale and normalize.
    if scale != 1.0 {
        for c in cb.iter_mut() {
            *c *= scale;
        }
    }

    // Build result sorted by centrality descending.
    let mut scored: Vec<(usize, f64)> = cb.into_iter().enumerate().collect();
    scored.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Betweenness);
    for (node, centrality) in scored {
        batch.push_node_f64(csr.node_name_raw(node as u32).to_string(), centrality);
    }
    batch
}

/// Run BFS from source `s` and accumulate betweenness contributions.
///
/// Brandes' single-source step:
/// 1. BFS from s, recording predecessors and shortest-path counts.
/// 2. Reverse BFS order, accumulating dependency scores.
fn brandes_from_source(csr: &CsrIndex, s: usize, n: usize, cb: &mut [f64]) {
    let mut stack: Vec<usize> = Vec::with_capacity(n);
    let mut predecessors: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut sigma = vec![0.0f64; n]; // shortest-path count
    let mut dist = vec![-1i64; n]; // BFS distance (-1 = unvisited)
    let mut delta = vec![0.0f64; n]; // dependency accumulator

    sigma[s] = 1.0;
    dist[s] = 0;

    let mut queue = VecDeque::new();
    queue.push_back(s);

    // BFS phase: discover shortest paths and predecessors.
    while let Some(v) = queue.pop_front() {
        stack.push(v);

        // Iterate undirected neighbors (out + in for undirected betweenness).
        let neighbors = undirected_neighbors(csr, v as u32);
        for w in neighbors {
            let w = w as usize;
            if dist[w] < 0 {
                // First visit.
                dist[w] = dist[v] + 1;
                queue.push_back(w);
            }
            if dist[w] == dist[v] + 1 {
                // w is a successor of v on a shortest path.
                sigma[w] += sigma[v];
                predecessors[w].push(v);
            }
        }
    }

    // Reverse accumulation phase.
    while let Some(w) = stack.pop() {
        for &v in &predecessors[w] {
            let contrib = (sigma[v] / sigma[w]) * (1.0 + delta[w]);
            delta[v] += contrib;
        }
        if w != s {
            cb[w] += delta[w];
        }
    }
}

#[cfg(test)]
#[path = "betweenness_tests.rs"]
mod tests;
