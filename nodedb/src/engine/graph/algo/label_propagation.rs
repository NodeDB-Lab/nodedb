// SPDX-License-Identifier: BUSL-1.1

//! Community Detection — Label Propagation Algorithm (LPA) on the CSR index.
//!
//! Each node adopts the most frequent label among its neighbors (ties broken
//! by smallest label for determinism). Iteration order is randomized with a
//! deterministic seed to avoid wave propagation artifacts.
//!
//! Performance target: 633K vertices / 34M edges in < 15s for 10 iterations.

use std::collections::HashMap;

use super::params::AlgoParams;
use super::progress::ProgressReporter;
use super::result::AlgoResultBatch;
use crate::engine::graph::algo::GraphAlgorithm;
use crate::engine::graph::csr::CsrIndex;

/// Run Label Propagation on the CSR index.
///
/// Returns an `AlgoResultBatch` with `(node_id, community_id)` rows.
/// Community IDs are dense node IDs — the label that "won" for each node.
pub fn run(csr: &CsrIndex, params: &AlgoParams) -> AlgoResultBatch {
    let n = csr.node_count();
    if n == 0 {
        return AlgoResultBatch::new(GraphAlgorithm::LabelPropagation);
    }

    let max_iter = params.iterations(10);
    let mut reporter = ProgressReporter::new(GraphAlgorithm::LabelPropagation, max_iter, None, n);

    // Initialize: each node is its own community.
    let mut labels: Vec<u32> = (0..n as u32).collect();

    // Deterministic node ordering — shuffled via Fisher-Yates with a
    // simple LCG PRNG seeded from node count (deterministic across runs
    // for the same graph). Randomized iteration order is critical:
    // sequential order causes wave propagation where early nodes dominate.
    let mut order: Vec<usize> = (0..n).collect();

    for iter in 1..=max_iter {
        // Shuffle order with deterministic seed (iteration-dependent so
        // each iteration processes in a different order).
        shuffle_deterministic(
            &mut order,
            (n as u64).wrapping_mul(iter as u64).wrapping_add(42),
        );

        let mut changed = 0usize;

        for &node in &order {
            let node_id = node as u32;

            // Count neighbor labels (both directions for undirected community detection).
            let mut label_counts: HashMap<u32, u32> = HashMap::new();

            for (_lid, neighbor) in csr.iter_out_edges_raw(node_id) {
                *label_counts.entry(labels[neighbor as usize]).or_insert(0) += 1;
            }
            for (_lid, neighbor) in csr.iter_in_edges_raw(node_id) {
                *label_counts.entry(labels[neighbor as usize]).or_insert(0) += 1;
            }

            if label_counts.is_empty() {
                continue; // Isolated node keeps its own label.
            }

            // Find the most frequent label. Ties broken by smallest label ID
            // for determinism.
            let Some(&max_count) = label_counts.values().max() else {
                continue;
            };
            let Some(best_label) = label_counts
                .iter()
                .filter(|&(_, count)| *count == max_count)
                .map(|(&label, _)| label)
                .min()
            else {
                continue;
            };

            if labels[node] != best_label {
                labels[node] = best_label;
                changed += 1;
            }
        }

        reporter.report_iteration(iter, Some(changed as f64));

        if changed == 0 {
            break; // Converged — no label changes.
        }
    }

    reporter.finish();

    // Build result.
    let mut batch = AlgoResultBatch::new(GraphAlgorithm::LabelPropagation);
    for (node, &label) in labels.iter().enumerate() {
        batch.push_node_i64(csr.node_name_raw(node as u32).to_string(), label as i64);
    }
    batch
}

/// Fisher-Yates shuffle with a simple LCG PRNG for deterministic ordering.
///
/// Uses a 64-bit linear congruential generator (Knuth's constants).
/// Not cryptographic — deterministic is the goal.
fn shuffle_deterministic(order: &mut [usize], seed: u64) {
    let mut state = seed | 1; // Ensure non-zero.
    let n = order.len();
    for i in (1..n).rev() {
        // LCG step.
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let j = (state >> 33) as usize % (i + 1);
        order.swap(i, j);
    }
}

#[cfg(test)]
#[path = "label_propagation_tests.rs"]
mod tests;
