// SPDX-License-Identifier: BUSL-1.1

//! Shared graph algorithm utilities.

use std::cmp::Ordering;

use crate::engine::graph::csr::CsrIndex;

/// Collect undirected neighbors of a node (out + in, deduplicated).
pub fn undirected_neighbors(csr: &CsrIndex, node: u32) -> Vec<u32> {
    let mut neighbors: Vec<u32> = csr.iter_out_edges_raw(node).map(|(_, dst)| dst).collect();
    for (_, src) in csr.iter_in_edges_raw(node) {
        if !neighbors.contains(&src) {
            neighbors.push(src);
        }
    }
    neighbors
}

/// Descending comparator for f64 scores that always places NaN **last**.
///
/// Finite values are ordered largest-first (descending). NaN is treated as
/// less than every finite value, so it sinks to the end of a sorted slice.
/// Two NaN values compare as `Equal` for a stable, deterministic sort.
///
/// Use this instead of `b.total_cmp(&a)` for output ranking: `total_cmp`
/// treats NaN as the maximum value, which would incorrectly sort it to the
/// front of a descending ranking.
pub(crate) fn cmp_desc_nan_last(a: f64, b: f64) -> Ordering {
    nodedb_types::numeric_cmp::cmp_f64_desc(a, b)
}

#[cfg(test)]
#[path = "util_tests.rs"]
mod tests;
