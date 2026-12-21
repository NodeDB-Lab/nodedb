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
use super::util::{cmp_desc_nan_last, undirected_neighbors};
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Betweenness Centrality on the CSR index.
///
/// `params.sample_size`: if set, only sample that many source nodes
/// (approximate). If `None`, compute exact centrality (all sources).
///
/// Returns `(node_id, centrality)` sorted by centrality descending.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::Betweenness);
    }

    let mut cb = vec![0.0f64; n];

    // Determine source nodes: all or sampled subset.
    let sources: Vec<usize> = match params.sample_size {
        Some(sample) if sample < n => {
            // Deterministic sampling via LCG.
            let mut state: u64 = (n as u64).wrapping_mul(0x517cc1b727220a95).wrapping_add(1);
            let mut selected = Vec::with_capacity(sample);
            let mut used = vec![false; n];
            while selected.len() < sample {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                let idx = (state >> 33) as usize % n;
                if !used[idx] {
                    used[idx] = true;
                    selected.push(idx);
                }
            }
            selected
        }
        _ => (0..n).collect(),
    };

    let scale = if params.sample_size.is_some() && sources.len() < n {
        // Scale approximate centrality to estimate full centrality.
        n as f64 / sources.len() as f64
    } else {
        1.0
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
