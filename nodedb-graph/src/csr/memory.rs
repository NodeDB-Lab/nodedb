// SPDX-License-Identifier: Apache-2.0

//! Memory estimation, access tracking, and prefetching for the CSR index.
//!
//! Provides RAM usage estimation for SpillController integration,
//! hot/cold node identification via access counting, and CPU cache
//! prefetch hints for BFS traversal optimization.

use std::mem::size_of;
use std::sync::atomic::{AtomicU32, Ordering};

use super::index::CsrIndex;

impl CsrIndex {
    /// Record a node access (called during traversals for hot/cold tracking).
    pub fn record_access(&self, node_id: u32) {
        let idx = node_id as usize;
        if idx < self.access_counts.len() {
            let c = &self.access_counts[idx];
            let _ = c.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1));
        }
    }

    /// Get nodes with access count below `threshold` (cold nodes).
    pub fn cold_nodes(&self, threshold: u32) -> Vec<u32> {
        self.access_counts
            .iter()
            .enumerate()
            .filter(|(_, c)| c.load(Ordering::Relaxed) <= threshold)
            .map(|(i, _)| i as u32)
            .collect()
    }

    /// Number of hot nodes (access count > 0).
    pub fn hot_node_count(&self) -> usize {
        self.access_counts
            .iter()
            .filter(|c| c.load(Ordering::Relaxed) > 0)
            .count()
    }

    /// Current query epoch (incremented per traversal call).
    pub fn query_epoch(&self) -> u64 {
        self.query_epoch
    }

    /// Reset access counters (called during compaction or periodically).
    pub fn reset_access_counts(&mut self) {
        self.access_counts.iter_mut().for_each(|c| *c.get_mut() = 0);
        self.query_epoch = 0;
    }

    /// Predictive prefetch: hint the OS to load a node's adjacency data
    /// into the page cache before the traversal touches it.
    ///
    /// For in-memory dense CSR, this prefetches the cache line containing
    /// the node's offset/target entries. For future mmap'd cold segments,
    /// this would call `madvise(MADV_WILLNEED)` on the relevant pages.
    ///
    /// Called during BFS planning: when adding nodes to the next frontier,
    /// prefetch their neighbors' data so it's resident when the BFS loop
    /// reaches them on the next iteration.
    #[inline]
    pub fn prefetch_node(&self, node_id: u32) {
        let idx = node_id as usize;
        if idx + 1 < self.out_offsets.len() {
            // SAFETY: We're just hinting the CPU to load this address.
            // The offset is within bounds (checked above). This is a
            // performance hint, not a correctness requirement.
            #[cfg(target_arch = "x86_64")]
            unsafe {
                let ptr = self.out_offsets.as_ptr().add(idx) as *const u8;
                std::arch::x86_64::_mm_prefetch(ptr as *const i8, std::arch::x86_64::_MM_HINT_T0);
            }
        }
    }

    /// Prefetch a batch of nodes (called during BFS frontier expansion).
    pub fn prefetch_batch(&self, node_ids: &[u32]) {
        for &id in node_ids {
            self.prefetch_node(id);
        }
    }

    /// Evaluate graph memory pressure and return promotion/demotion hints.
    ///
    /// Uses SpillController-compatible thresholds (90%/75% hysteresis):
    /// - Above spill threshold: demote cold nodes (spill to potential mmap)
    /// - Below restore threshold: promote warm nodes back to hot RAM
    ///
    /// `utilization` = estimated memory usage as percentage (0-100).
    /// Returns `(nodes_to_demote, nodes_to_promote)` counts.
    pub fn evaluate_memory_pressure(
        &self,
        utilization: u8,
        spill_threshold: u8,
        restore_threshold: u8,
    ) -> (usize, usize) {
        if utilization >= spill_threshold {
            // Above spill threshold: identify cold nodes to demote.
            let cold = self.cold_nodes(0);
            (cold.len(), 0)
        } else if utilization <= restore_threshold {
            // Below restore threshold: all nodes can stay hot.
            (0, self.node_count())
        } else {
            // In hysteresis band: no action.
            (0, 0)
        }
    }

    /// Estimated memory usage of the CSR index in bytes, computed in O(1).
    ///
    /// Used for SpillController utilization calculation.
    pub fn estimated_memory_bytes(&self) -> usize {
        let offsets = (self.out_offsets.len() + self.in_offsets.len()) * size_of::<u32>();
        let targets = (self.out_targets.len() + self.in_targets.len()) * size_of::<u32>();
        let labels = (self.out_labels.len() + self.in_labels.len()) * size_of::<u32>();
        let collections =
            (self.out_collections.len() + self.in_collections.len()) * size_of::<u32>();
        let weights = (self.out_weights.as_ref().map_or(0, |w| w.len())
            + self.in_weights.as_ref().map_or(0, |w| w.len()))
            * size_of::<f64>();
        let edge_ids = (self.out_edge_ids.as_ref().map_or(0, |e| e.len())
            + self.in_edge_ids.as_ref().map_or(0, |e| e.len()))
            * size_of::<u32>();
        let buffer_headers = (self.buffer_out.len() + self.buffer_in.len())
            * size_of::<Vec<(u32, u32)>>()
            + (self.buffer_out_collections.len()
                + self.buffer_in_collections.len()
                + self.buffer_out_edge_ids.len()
                + self.buffer_in_edge_ids.len())
                * size_of::<Vec<u32>>()
            + (self.buffer_out_weights.len() + self.buffer_in_weights.len())
                * size_of::<Vec<f64>>();
        let node_labels = self.node_label_bits.len() * size_of::<u64>()
            + self.node_label_to_id.len() * size_of::<(String, u8)>();
        let surrogates = self.collection_surrogates.len() * size_of::<((u32, u32), u32)>()
            + self.surrogate_to_local.len() * size_of::<(u32, (u32, u32))>();
        let deleted_edges = self.deleted_edges.len() * size_of::<(u32, u32, u32, u32, u32)>();
        let reverse_maps = (self.node_to_id.len()
            + self.label_to_id.len()
            + self.collection_to_id.len()
            + self.edge_id_to_id.len())
            * size_of::<(String, u32)>();
        let access_counts = self.access_counts.len() * size_of::<AtomicU32>();

        offsets
            + targets
            + labels
            + collections
            + weights
            + edge_ids
            + buffer_headers
            + self.buffer_bytes
            + node_labels
            + surrogates
            + deleted_edges
            + reverse_maps
            + access_counts
            + self.interned_string_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::csr::index::types::interned_string_entry_bytes;
    use crate::test_support::test_memory;
    use nodedb_types::Surrogate;

    fn ground_truth_buffer_bytes(csr: &CsrIndex) -> usize {
        let pairs: usize = csr
            .buffer_out
            .iter()
            .chain(csr.buffer_in.iter())
            .map(|b| b.len() * size_of::<(u32, u32)>())
            .sum();
        let colls_eids: usize = csr
            .buffer_out_collections
            .iter()
            .chain(csr.buffer_in_collections.iter())
            .chain(csr.buffer_out_edge_ids.iter())
            .chain(csr.buffer_in_edge_ids.iter())
            .map(|b| b.len() * size_of::<u32>())
            .sum();
        let weights: usize = csr
            .buffer_out_weights
            .iter()
            .chain(csr.buffer_in_weights.iter())
            .map(|b| b.len() * size_of::<f64>())
            .sum();
        pairs + colls_eids + weights
    }

    fn ground_truth_interned_string_bytes(csr: &CsrIndex) -> usize {
        csr.id_to_node
            .iter()
            .chain(csr.id_to_label.iter())
            .chain(csr.id_to_collection.iter())
            .chain(csr.id_to_edge_id.iter())
            .chain(csr.node_label_names.iter())
            .map(|s| interned_string_entry_bytes(s))
            .sum()
    }

    fn ground_truth_estimated_memory_bytes(csr: &CsrIndex) -> usize {
        let offsets = (csr.out_offsets.len() + csr.in_offsets.len()) * size_of::<u32>();
        let targets = (csr.out_targets.len() + csr.in_targets.len()) * size_of::<u32>();
        let labels = (csr.out_labels.len() + csr.in_labels.len()) * size_of::<u32>();
        let collections = (csr.out_collections.len() + csr.in_collections.len()) * size_of::<u32>();
        let weights = (csr.out_weights.as_ref().map_or(0, |w| w.len())
            + csr.in_weights.as_ref().map_or(0, |w| w.len()))
            * size_of::<f64>();
        let edge_ids = (csr.out_edge_ids.as_ref().map_or(0, |e| e.len())
            + csr.in_edge_ids.as_ref().map_or(0, |e| e.len()))
            * size_of::<u32>();
        let buffer_headers = (csr.buffer_out.len() + csr.buffer_in.len())
            * size_of::<Vec<(u32, u32)>>()
            + (csr.buffer_out_collections.len()
                + csr.buffer_in_collections.len()
                + csr.buffer_out_edge_ids.len()
                + csr.buffer_in_edge_ids.len())
                * size_of::<Vec<u32>>()
            + (csr.buffer_out_weights.len() + csr.buffer_in_weights.len()) * size_of::<Vec<f64>>();
        let node_labels = csr.node_label_bits.len() * size_of::<u64>()
            + csr.node_label_to_id.len() * size_of::<(String, u8)>();
        let surrogates = csr.collection_surrogates.len() * size_of::<((u32, u32), u32)>()
            + csr.surrogate_to_local.len() * size_of::<(u32, (u32, u32))>();
        let deleted_edges = csr.deleted_edges.len() * size_of::<(u32, u32, u32, u32, u32)>();
        let reverse_maps = (csr.node_to_id.len()
            + csr.label_to_id.len()
            + csr.collection_to_id.len()
            + csr.edge_id_to_id.len())
            * size_of::<(String, u32)>();
        let access_counts = csr.access_counts.len() * size_of::<AtomicU32>();

        offsets
            + targets
            + labels
            + collections
            + weights
            + edge_ids
            + buffer_headers
            + ground_truth_buffer_bytes(csr)
            + node_labels
            + surrogates
            + deleted_edges
            + reverse_maps
            + access_counts
            + ground_truth_interned_string_bytes(csr)
    }

    fn assert_memory_parity(csr: &CsrIndex) {
        assert_eq!(csr.buffer_bytes, ground_truth_buffer_bytes(csr));
        assert_eq!(
            csr.interned_string_bytes,
            ground_truth_interned_string_bytes(csr)
        );
        assert_eq!(
            csr.estimated_memory_bytes(),
            ground_truth_estimated_memory_bytes(csr)
        );
    }

    #[test]
    fn access_tracking() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge("a", "L", "b").unwrap();
        csr.add_edge("b", "L", "c").unwrap();

        let a_id = csr.node_id_raw("a").unwrap();
        assert_eq!(csr.hot_node_count(), 0);

        csr.record_access(a_id);
        csr.record_access(a_id);
        assert_eq!(csr.hot_node_count(), 1);

        let cold = csr.cold_nodes(0);
        assert!(!cold.contains(&a_id));
        assert_eq!(cold.len(), 2); // b and c

        csr.reset_access_counts();
        assert_eq!(csr.hot_node_count(), 0);
    }

    #[test]
    fn memory_estimation_includes_weights() {
        let mut unweighted = CsrIndex::new(test_memory());
        unweighted.add_edge("a", "L", "b").unwrap();

        let mut weighted = CsrIndex::new(test_memory());
        weighted.add_edge_weighted("a", "L", "b", 5.0).unwrap();

        // Weighted graph uses more memory.
        assert!(weighted.estimated_memory_bytes() > unweighted.estimated_memory_bytes());
    }

    #[test]
    fn evaluate_memory_pressure_hysteresis() {
        let mut csr = CsrIndex::new(test_memory());
        csr.add_edge("a", "L", "b").unwrap();

        // Above spill threshold.
        let (demote, promote) = csr.evaluate_memory_pressure(95, 90, 75);
        assert!(demote > 0);
        assert_eq!(promote, 0);

        // Below restore threshold.
        let (demote, promote) = csr.evaluate_memory_pressure(60, 90, 75);
        assert_eq!(demote, 0);
        assert!(promote > 0);

        // In hysteresis band.
        let (demote, promote) = csr.evaluate_memory_pressure(80, 90, 75);
        assert_eq!(demote, 0);
        assert_eq!(promote, 0);
    }

    #[test]
    fn memory_counters_match_ground_truth_across_mutations_and_restores() {
        let mut csr = CsrIndex::new(test_memory());
        assert_memory_parity(&csr);

        csr.add_node("isolated").unwrap();
        csr.add_node_label("isolated", "Temp").unwrap();
        assert_memory_parity(&csr);
        csr.remove_node_label("isolated", "Temp");
        csr.withdraw_newest_node_label("Temp").unwrap();
        csr.withdraw_newest_node("isolated").unwrap();
        assert_memory_parity(&csr);

        csr.add_edge_in_collection("a", "KNOWS", "b", "c1").unwrap();
        csr.add_edge_in_collection("b", "KNOWS", "c", "c2").unwrap();
        assert_memory_parity(&csr);

        // Backfill weights and edge_ids on existing buffered edges.
        csr.add_edge_weighted_in_collection("a", "LIKES", "c", "c1", 2.5)
            .unwrap();
        assert_memory_parity(&csr);
        csr.add_edge_weighted_with_id_in_collection("a", "LIKES", "c", "e1", "c1", 4.0)
            .unwrap();
        assert_memory_parity(&csr);

        // Put, reweigh, remove, and remove_node_edges on buffered edges.
        csr.put_edge_in_collection("c", "FOLLOWS", "d", "c2", 1.0)
            .unwrap();
        csr.put_edge_in_collection("c", "FOLLOWS", "d", "c2", 3.5)
            .unwrap();
        assert_memory_parity(&csr);
        csr.remove_edge_in_collection("c", "FOLLOWS", "d", "c2");
        assert_memory_parity(&csr);

        csr.set_node_surrogate("c1", "a", Surrogate::new(10));
        csr.set_node_surrogate("c2", "b", Surrogate::new(20));
        csr.restore_node_surrogate("c2", "b", 0);
        assert_memory_parity(&csr);

        // Compact into dense arrays, add buffered edges, tombstone dense edges, remove_node_edges.
        csr.compact().unwrap();
        assert_eq!(csr.buffer_bytes, 0);
        assert_memory_parity(&csr);

        csr.put_edge_with_id_in_collection("a", "LIKES", "c", "e1", "c1", 9.0)
            .unwrap();
        csr.add_edge_in_collection("d", "EDGE", "e", "c2").unwrap();
        assert_memory_parity(&csr);
        csr.remove_edge_in_collection("b", "KNOWS", "c", "c2");
        assert_memory_parity(&csr);
        csr.remove_node_edges("d");
        assert_memory_parity(&csr);

        // Remove collection (buffered + dense + trailing remap).
        csr.add_edge_in_collection("x", "L", "y", "c3").unwrap();
        csr.remove_collection("c1");
        assert_memory_parity(&csr);

        // Checkpoint roundtrip restores exact running counters.
        let bytes = csr.checkpoint_to_bytes().unwrap();
        let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
            .unwrap()
            .unwrap();
        assert_memory_parity(&restored);

        // Concurrent rebuild install_node_labels + journal replay.
        csr.add_node_label("a", "Person").unwrap();
        let seed = csr.begin_rebuild(1 << 20).unwrap();
        csr.add_edge_weighted_with_id_in_collection("y", "L", "z", "e9", "c3", 7.0)
            .unwrap();
        csr.add_node_label("z", "Account").unwrap();
        let rebuilt = seed.build(test_memory()).unwrap();
        let installed = csr.finish_rebuild(rebuilt, test_memory()).unwrap();
        assert_memory_parity(&installed);
        assert_memory_parity(&csr);
    }
}
