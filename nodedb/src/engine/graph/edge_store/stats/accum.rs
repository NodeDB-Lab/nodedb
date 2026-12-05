// SPDX-License-Identifier: BUSL-1.1

//! Per-collection historical stats accumulator shared across historical
//! collection and tenant scans.

use std::collections::HashMap;

use crate::engine::graph::edge_store::temporal::keys::is_sentinel;

use super::table::CollectionStats;

struct BaseVersionEntry {
    latest_sys: i64,
    is_sentinel: bool,
    label: String,
    src: String,
    dst: String,
    edge_id: String,
}

impl Default for BaseVersionEntry {
    fn default() -> Self {
        Self {
            latest_sys: i64::MIN,
            is_sentinel: true,
            label: String::new(),
            src: String::new(),
            dst: String::new(),
            edge_id: String::new(),
        }
    }
}

#[derive(Default)]
pub(super) struct CollectionAccum {
    bases: HashMap<(String, String, String, String), BaseVersionEntry>,
}

impl CollectionAccum {
    /// Record one visible version of `(src, label, dst, edge_id)` at `sys`,
    /// retaining whichever version has the greatest `sys` at or before `as_of`.
    pub(super) fn record(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        sys: i64,
        bytes: &[u8],
    ) {
        let base = (
            src.to_string(),
            label.to_string(),
            dst.to_string(),
            edge_id.to_string(),
        );
        let entry = self.bases.entry(base).or_default();
        if sys > entry.latest_sys {
            entry.latest_sys = sys;
            entry.is_sentinel = is_sentinel(bytes);
            entry.label = label.to_string();
            entry.src = src.to_string();
            entry.dst = dst.to_string();
            entry.edge_id = edge_id.to_string();
        }
    }

    /// Materialise accumulated live versions into [`CollectionStats`].
    pub(super) fn into_collection_stats(self, collection: String) -> CollectionStats {
        let mut edge_count = 0u64;
        let mut label_counts: HashMap<String, u64> = HashMap::new();
        let mut node_refs: HashMap<String, u32> = HashMap::new();
        let mut logical_edges = Vec::new();

        for entry in self.bases.into_values() {
            if entry.is_sentinel {
                continue;
            }
            edge_count += 1;
            *label_counts.entry(entry.label.clone()).or_insert(0) += 1;
            *node_refs.entry(entry.src.clone()).or_insert(0) += 1;
            if entry.src != entry.dst {
                *node_refs.entry(entry.dst.clone()).or_insert(0) += 1;
            }
            logical_edges.push((entry.src, entry.label, entry.dst, entry.edge_id));
        }

        let distinct_node_count = node_refs.len() as u64;
        let distinct_label_count = label_counts.len() as u64;
        let mut labels: Vec<(String, u64)> = label_counts.into_iter().collect();
        labels.sort_by(|a, b| a.0.cmp(&b.0));

        CollectionStats {
            collection,
            edge_count,
            distinct_node_count,
            distinct_label_count,
            labels,
            logical_edges,
            exact_scan: true,
        }
    }
}
