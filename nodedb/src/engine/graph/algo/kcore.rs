// SPDX-License-Identifier: BUSL-1.1

//! k-Core Decomposition — Batagelj-Zaversnik peeling algorithm.
//!
//! Iteratively removes nodes with degree < k, increasing k until the
//! graph is empty. Returns the coreness value per node: the maximum k
//! such that the node belongs to the k-core.
//!
//! Algorithm: O(E) — Batagelj-Zaversnik. Maintain a degree array, process
//! nodes in order of degree, decrement neighbor degrees when removing a node.
//!
//! ArcadeDB doesn't have this — competitive differentiator.
//! Useful for: identifying dense subgraphs, network resilience, community structure.

use std::collections::HashSet;

use super::result::AlgoResultBatch;
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run k-Core Decomposition on the CSR index.
///
/// Returns `(node_id, coreness)` rows sorted by coreness descending.
pub fn run(csr: &CsrIndex) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::KCore);
    }

    // Build undirected neighbor lists and compute initial degrees.
    let neighbor_lists: Vec<HashSet<u32>> = (0..n)
        .map(|i| {
            let node = i as u32;
            let mut set = HashSet::new();
            for (_, dst) in csr.iter_out_edges_raw(node) {
                if dst != node {
                    set.insert(dst);
                }
            }
            for (_, src) in csr.iter_in_edges_raw(node) {
                if src != node {
                    set.insert(src);
                }
            }
            set
        })
        .collect();

    let mut degree: Vec<usize> = neighbor_lists.iter().map(|s| s.len()).collect();
    let max_degree = degree.iter().copied().max().unwrap_or(0);

    // Batagelj-Zaversnik: sort nodes by degree using bin-sort.
    // bin[d] = list of nodes with current degree d.
    let mut bin: Vec<Vec<usize>> = vec![Vec::new(); max_degree + 1];
    for (i, &d) in degree.iter().enumerate() {
        bin[d].push(i);
    }

    // Position of each node in the processing order (for O(1) degree update).
    let mut coreness = vec![0usize; n];
    let mut processed = vec![false; n];

    // Process nodes in order of non-decreasing degree.
    for k in 0..=max_degree {
        // Process all nodes currently in bin[k].
        // Note: nodes may be added to bin[k] during processing as their
        // neighbors' degrees decrease.
        let mut idx = 0;
        while idx < bin[k].len() {
            let v = bin[k][idx];
            idx += 1;

            if processed[v] {
                continue;
            }
            processed[v] = true;
            coreness[v] = k;

            // For each unprocessed neighbor, decrease their degree.
            for &u in &neighbor_lists[v] {
                let ui = u as usize;
                if !processed[ui] && degree[ui] > k {
                    let old_deg = degree[ui];
                    degree[ui] = old_deg - 1;
                    let new_deg = degree[ui];
                    // Move u from bin[old_deg] to bin[new_deg].
                    // Since new_deg might be k (current level), add to current bin.
                    bin[new_deg].push(ui);
                }
            }
        }
    }

    // Build result sorted by coreness descending.
    let mut scored: Vec<(usize, usize)> = coreness.into_iter().enumerate().collect();
    scored.sort_by_key(|&(_, k)| std::cmp::Reverse(k));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::KCore);
    for (node, k) in scored {
        batch.push_node_i64(csr.node_name_raw(node as u32).to_string(), k as i64);
    }
    batch
}

#[cfg(test)]
#[path = "kcore_tests.rs"]
mod tests;
