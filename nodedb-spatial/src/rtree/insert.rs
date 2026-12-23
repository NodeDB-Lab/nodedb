// SPDX-License-Identifier: Apache-2.0

//! R*-tree insertion with overflow treatment (forced reinsert).

use nodedb_types::{BboxSpace, BoundingBox};

use super::node::{ChildRef, NodeKind, REINSERT_COUNT_LEAF, RTreeEntry};
use super::split::split_node;
use super::tree::RTree;

impl RTree {
    /// Insert an entry into the R-tree. It fixes the tree's SRID.
    pub fn insert(&mut self, entry: RTreeEntry) {
        self.srid_fixed = true;
        let mut reinserted_levels = Vec::new();
        insert_entry(self, entry, 0, &mut reinserted_levels);
        self.len += 1;
    }

    /// Insert with reinsert tracking (used internally and by delete).
    pub(crate) fn reinsert_entry(&mut self, entry: RTreeEntry) {
        let mut reinserted = Vec::new();
        insert_entry(self, entry, 0, &mut reinserted);
    }
}

fn insert_entry(
    tree: &mut RTree,
    entry: RTreeEntry,
    target_level: u32,
    reinserted_levels: &mut Vec<u32>,
) {
    let mut path = Vec::new();
    let leaf_idx = choose_subtree(tree, tree.root, &entry.bbox, target_level, &mut path);

    match &mut tree.nodes[leaf_idx].kind {
        NodeKind::Leaf { entries } => entries.push(entry),
        NodeKind::Internal { .. } => {
            // choose_subtree guarantees a leaf at target_level; if we reach
            // here the tree structure is corrupted. Insert into root as
            // a fallback rather than crashing a production system.
            debug_assert!(false, "choose_subtree must return a leaf node");
            return;
        }
    }
    tree.nodes[leaf_idx].recompute_bbox(tree.space);

    if tree.nodes[leaf_idx].is_overflow() {
        treat_overflow(tree, &path, reinserted_levels);
    } else {
        propagate_bbox(tree, &path);
    }
}

/// Propagate updated node bounding boxes along `path` from leaf to root.
pub(crate) fn propagate_bbox(tree: &mut RTree, path: &[usize]) {
    for window in path.windows(2).rev() {
        let parent_idx = window[0];
        let child_idx = window[1];
        let child_bbox = tree.nodes[child_idx].bbox;
        if let NodeKind::Internal { children } = &mut tree.nodes[parent_idx].kind {
            for child in children.iter_mut() {
                if child.node_idx == child_idx {
                    child.bbox = child_bbox;
                    break;
                }
            }
        }
        tree.nodes[parent_idx].recompute_bbox(tree.space);
    }
}

/// R*-tree ChooseSubtree: navigate to the best leaf for this entry, recording
/// the root-to-leaf ancestor path in `path`.
fn choose_subtree(
    tree: &RTree,
    node_idx: usize,
    entry_bbox: &BoundingBox,
    target_level: u32,
    path: &mut Vec<usize>,
) -> usize {
    path.push(node_idx);
    let node = &tree.nodes[node_idx];
    if node.level == target_level {
        return node_idx;
    }

    match &node.kind {
        NodeKind::Leaf { .. } => node_idx,
        NodeKind::Internal { children } => {
            if children.is_empty() {
                return node_idx;
            }
            let best = if tree.nodes[children[0].node_idx].is_leaf() {
                choose_least_overlap(children, entry_bbox, tree.space)
            } else {
                choose_least_enlargement(children, entry_bbox, tree.space)
            };
            choose_subtree(
                tree,
                children[best].node_idx,
                entry_bbox,
                target_level,
                path,
            )
        }
    }
}

fn choose_least_enlargement(
    children: &[ChildRef],
    entry_bbox: &BoundingBox,
    space: BboxSpace,
) -> usize {
    let mut best = 0;
    let mut best_enlarge = f64::INFINITY;
    let mut best_area = f64::INFINITY;
    for (i, child) in children.iter().enumerate() {
        let enlarge = child.bbox.enlargement_in(entry_bbox, space);
        let area = child.bbox.area();
        if enlarge < best_enlarge || (enlarge == best_enlarge && area < best_area) {
            best = i;
            best_enlarge = enlarge;
            best_area = area;
        }
    }
    best
}

fn choose_least_overlap(
    children: &[ChildRef],
    entry_bbox: &BoundingBox,
    space: BboxSpace,
) -> usize {
    let mut best = 0;
    let mut best_oi = f64::INFINITY;
    let mut best_enlarge = f64::INFINITY;
    let mut best_area = f64::INFINITY;
    for (i, child) in children.iter().enumerate() {
        let enlarged = child.bbox.union_in(entry_bbox, space);
        let mut before = 0.0_f64;
        let mut after = 0.0_f64;
        for (j, other) in children.iter().enumerate() {
            if j != i {
                before += child.bbox.overlap_area(&other.bbox);
                after += enlarged.overlap_area(&other.bbox);
            }
        }
        let oi = after - before;
        let enlarge = child.bbox.enlargement_in(entry_bbox, space);
        let area = child.bbox.area();
        if oi < best_oi
            || (oi == best_oi && enlarge < best_enlarge)
            || (oi == best_oi && enlarge == best_enlarge && area < best_area)
        {
            best = i;
            best_oi = oi;
            best_enlarge = enlarge;
            best_area = area;
        }
    }
    best
}

/// R*-tree overflow: forced reinsert first, then split on second overflow.
fn treat_overflow(tree: &mut RTree, path: &[usize], reinserted_levels: &mut Vec<u32>) {
    let Some(&node_idx) = path.last() else {
        return;
    };
    let level = tree.nodes[node_idx].level;
    if node_idx != tree.root && !reinserted_levels.contains(&level) {
        reinserted_levels.push(level);
        let entries = forced_reinsert(tree, node_idx);
        propagate_bbox(tree, path);
        for entry in entries {
            insert_entry(tree, entry, 0, reinserted_levels);
        }
    } else {
        split_node(tree, path);
    }
}

/// Remove the farthest entries from node center and return for reinsertion.
fn forced_reinsert(tree: &mut RTree, node_idx: usize) -> Vec<RTreeEntry> {
    let reinsert_count = if tree.nodes[node_idx].is_leaf() {
        REINSERT_COUNT_LEAF
    } else {
        0
    };
    if reinsert_count == 0 {
        return Vec::new();
    }

    let center_lng = (tree.nodes[node_idx].bbox.min_lng + tree.nodes[node_idx].bbox.max_lng) / 2.0;
    let center_lat = (tree.nodes[node_idx].bbox.min_lat + tree.nodes[node_idx].bbox.max_lat) / 2.0;

    if let NodeKind::Leaf { entries } = &mut tree.nodes[node_idx].kind {
        entries.sort_by(|a, b| {
            let da = dist_sq_center(center_lng, center_lat, &a.bbox);
            let db = dist_sq_center(center_lng, center_lat, &b.bbox);
            db.partial_cmp(&da).unwrap_or(std::cmp::Ordering::Equal)
        });
        let removed: Vec<RTreeEntry> = entries.drain(..reinsert_count).collect();
        tree.nodes[node_idx].recompute_bbox(tree.space);
        removed
    } else {
        Vec::new()
    }
}

fn dist_sq_center(lng: f64, lat: f64, bbox: &BoundingBox) -> f64 {
    let cx = (bbox.min_lng + bbox.max_lng) / 2.0;
    let cy = (bbox.min_lat + bbox.max_lat) / 2.0;
    (lng - cx).powi(2) + (lat - cy).powi(2)
}

#[cfg(test)]
mod tests {
    use super::super::node::{INTERNAL_CAPACITY, LEAF_CAPACITY};
    use super::super::tree_srid::TreeSrid;
    use super::*;
    use crate::test_support::test_memory;

    fn assert_bbox_eq(actual: &BoundingBox, expected: &BoundingBox) {
        assert_eq!(
            (
                actual.min_lng.to_bits(),
                actual.min_lat.to_bits(),
                actual.max_lng.to_bits(),
                actual.max_lat.to_bits(),
            ),
            (
                expected.min_lng.to_bits(),
                expected.min_lat.to_bits(),
                expected.max_lng.to_bits(),
                expected.max_lat.to_bits(),
            ),
            "bbox mismatch: actual={actual:?}, expected={expected:?}"
        );
    }

    fn assert_bbox_invariants(tree: &RTree, node_idx: usize) -> BoundingBox {
        let node = &tree.nodes[node_idx];
        match &node.kind {
            NodeKind::Leaf { entries } => {
                assert!(!entries.is_empty());
                let expected = entries[1..]
                    .iter()
                    .fold(entries[0].bbox, |acc, e| acc.union_in(&e.bbox, tree.space));
                assert_bbox_eq(&node.bbox, &expected);
                node.bbox
            }
            NodeKind::Internal { children } => {
                assert!(!children.is_empty());
                let first_child = assert_bbox_invariants(tree, children[0].node_idx);
                assert_bbox_eq(&children[0].bbox, &first_child);
                let mut expected = first_child;
                for c in &children[1..] {
                    let child_bbox = assert_bbox_invariants(tree, c.node_idx);
                    assert_bbox_eq(&c.bbox, &child_bbox);
                    expected = expected.union_in(&child_bbox, tree.space);
                }
                assert_bbox_eq(&node.bbox, &expected);
                node.bbox
            }
        }
    }

    #[test]
    fn multilevel_insert_and_split_propagate_ancestor_bboxes() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        let initial_count = (LEAF_CAPACITY * INTERNAL_CAPACITY + 100) as u64;
        for i in 0..initial_count {
            let x = (i % 30) as f64 * 0.25;
            let y = (i / 30) as f64 * 0.25;
            tree.insert(RTreeEntry {
                id: i,
                bbox: BoundingBox::from_point(x, y),
            });
        }
        assert!(
            tree.nodes[tree.root].level >= 2,
            "expected >= 3 tree levels, got root level {}",
            tree.nodes[tree.root].level
        );
        assert_bbox_invariants(&tree, tree.root);

        // Non-overflowing insert well outside all existing ancestor bboxes.
        let outlier_id = initial_count;
        tree.insert(RTreeEntry {
            id: outlier_id,
            bbox: BoundingBox::from_point(50.0, 50.0),
        });
        assert_bbox_invariants(&tree, tree.root);
        let hits = tree.search(&BoundingBox::new(49.5, 49.5, 50.5, 50.5));
        assert_eq!(
            hits.iter().map(|e| e.id).collect::<Vec<_>>(),
            vec![outlier_id]
        );
        let nn = tree.nearest(50.0, 50.0, 1);
        assert_eq!(nn.len(), 1);
        assert_eq!(nn[0].entry_id, outlier_id);

        // Trigger forced reinsert and leaf splits in a distant cluster without overflowing root.
        let cluster_start = outlier_id + 1;
        let cluster_count = (LEAF_CAPACITY + 10) as u64;
        for k in 0..cluster_count {
            let id = cluster_start + k;
            let x = -40.0 - (k % 8) as f64 * 0.1;
            let y = -40.0 - (k / 8) as f64 * 0.1;
            tree.insert(RTreeEntry {
                id,
                bbox: BoundingBox::from_point(x, y),
            });
        }
        assert_bbox_invariants(&tree, tree.root);
        let far_hits = tree.search(&BoundingBox::new(-45.0, -45.0, -39.0, -39.0));
        assert_eq!(far_hits.len(), cluster_count as usize);
        let far_nn = tree.nearest(-40.0, -40.0, cluster_count as usize);
        assert_eq!(far_nn.len(), cluster_count as usize);
        assert!(far_nn.iter().all(|r| r.entry_id >= cluster_start));
    }
}
