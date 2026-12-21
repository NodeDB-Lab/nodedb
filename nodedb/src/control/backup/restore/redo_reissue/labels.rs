// SPDX-License-Identifier: BUSL-1.1

//! Restored node labels as label units.
//!
//! A backup carries every node's current label set and every label version.
//! Each node re-issues to the owner home of its labels
//! ([`HomedRecord::NodeLabels`]), where every label write of the node
//! routes. Its versions re-issue in ascending system time, each at its
//! original system time, so the restored node keeps its label history.
//! Labels belong to no collection: a node keeps its id across the move into
//! the destination database.

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::RestoredNodeLabels;

use crate::types::{HomedRecord, NodeLabelVersionEntry, NodeLabelsEntry, RecordHomes, VShardId};

/// The restored nodes of each home vShard, in node order.
pub(super) type HomedLabels = BTreeMap<VShardId, Vec<RestoredNodeLabels>>;

fn foreign_tenant(found: u64, tenant_id: u64) -> crate::Error {
    crate::Error::Serialization {
        format: "backup".into(),
        detail: format!(
            "restore: a node label section of tenant {found} is in the backup of tenant \
             {tenant_id}"
        ),
    }
}

/// Every node `current` or `versions` names, with its versions and its
/// current label set, grouped by home vShard. Every entry must belong to
/// `tenant_id`.
pub(super) fn label_units(
    tenant_id: u64,
    current: Vec<NodeLabelsEntry>,
    versions: Vec<NodeLabelVersionEntry>,
) -> crate::Result<HomedLabels> {
    let mut nodes: BTreeMap<String, RestoredNodeLabels> = BTreeMap::new();
    let mut by_ordinal: BTreeMap<String, BTreeMap<i64, Vec<String>>> = BTreeMap::new();
    for (_, tid, node, ordinal, labels) in versions {
        if tid != tenant_id {
            return Err(foreign_tenant(tid, tenant_id));
        }
        by_ordinal.entry(node).or_default().insert(ordinal, labels);
    }
    for (_, tid, node, labels) in current {
        if tid != tenant_id {
            return Err(foreign_tenant(tid, tenant_id));
        }
        nodes
            .entry(node.clone())
            .or_insert_with(|| empty(node))
            .current = labels;
    }
    for (node, ordinals) in by_ordinal {
        nodes
            .entry(node.clone())
            .or_insert_with(|| empty(node))
            .versions = ordinals.into_iter().collect();
    }
    let mut homed = HomedLabels::new();
    for (node, restored) in nodes {
        let home = RecordHomes::of(HomedRecord::NodeLabels { node: &node }).owner();
        homed.entry(home).or_default().push(restored);
    }
    Ok(homed)
}

fn empty(node_id: String) -> RestoredNodeLabels {
    RestoredNodeLabels {
        node_id,
        versions: Vec::new(),
        current: Vec::new(),
    }
}

/// The encoded weight of one restored node, for sizing batches: its
/// versions plus its current set as units, and their bytes.
pub(super) fn label_weight(node: &RestoredNodeLabels) -> (usize, usize) {
    let labels_len = |labels: &[String]| labels.iter().map(String::len).sum::<usize>();
    let bytes = node.node_id.len()
        + labels_len(&node.current)
        + node
            .versions
            .iter()
            .map(|(_, labels)| 8 + labels_len(labels))
            .sum::<usize>();
    (node.versions.len() + 1, bytes)
}

#[cfg(test)]
#[path = "labels_tests.rs"]
mod tests;
