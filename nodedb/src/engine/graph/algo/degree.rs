// SPDX-License-Identifier: BUSL-1.1

//! Degree Centrality — normalized degree per node.
//!
//! `DC(v) = degree(v) / (n - 1)` where degree is in-degree, out-degree,
//! or total depending on the direction parameter.
//!
//! O(V) — reads degrees directly from CSR offset arrays.

use super::params::AlgoParams;
use super::result::AlgoResultBatch;
use super::util::cmp_desc_nan_last;
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Degree Centrality on the CSR index.
///
/// Direction parameter: "in", "out", or "both" (default: "both").
/// Returns `(node_id, centrality)` rows sorted by centrality descending.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::Degree);
    }

    let dir = params.direction.as_deref().unwrap_or("BOTH").to_uppercase();

    let normalizer = if n > 1 { (n - 1) as f64 } else { 1.0 };

    let mut scored: Vec<(usize, f64)> = (0..n)
        .map(|i| {
            let node_id = i as u32;
            let deg = match dir.as_str() {
                "IN" => csr.in_degree_raw(node_id),
                "OUT" => csr.out_degree_raw(node_id),
                _ => csr.out_degree_raw(node_id) + csr.in_degree_raw(node_id),
            };
            (i, deg as f64 / normalizer)
        })
        .collect();

    scored.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));

    let mut batch = AlgoResultBatch::new(GraphAlgorithm::Degree);
    for (node, centrality) in scored {
        batch.push_node_f64(csr.node_name_raw(node as u32).to_string(), centrality);
    }
    batch
}

#[cfg(test)]
#[path = "degree_tests.rs"]
mod tests;
