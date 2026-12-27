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
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,    // both NaN → tie, stays put
        (true, false) => Ordering::Greater, // a is NaN → a after b (sinks)
        (false, true) => Ordering::Less,    // b is NaN → a before b (floats up)
        (false, false) => b.total_cmp(&a),  // both finite → descending
    }
}

/// Select `sample_size` distinct node indices in `0..n` via a deterministic LCG
/// when `1 <= sample_size < n`. Returns `None` when exact all-node execution
/// applies (`None`, `Some(0)`, or `Some(k)` with `k >= n`).
pub(crate) fn sample_nodes(n: usize, sample_size: Option<usize>) -> Option<Vec<usize>> {
    let sample = match sample_size {
        Some(k) if k > 0 && k < n => k,
        _ => return None,
    };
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
    Some(selected)
}

#[cfg(test)]
#[path = "util_tests.rs"]
mod tests;
