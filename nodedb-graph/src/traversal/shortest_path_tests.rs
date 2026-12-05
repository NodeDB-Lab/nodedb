// SPDX-License-Identifier: Apache-2.0

use super::DEFAULT_MAX_VISITED;
use crate::csr::CsrIndex;
use crate::overlay_delta::GraphOverlayDelta;
use crate::path_params::ShortestPathParams;
use crate::test_support::{chain_csr, long_chain_csr, test_memory};

fn path_params<'a>(
    src: &'a str,
    dst: &'a str,
    label_filter: &'a [&'a str],
    max_depth: usize,
    frontier_bitmap: Option<&'a nodedb_types::SurrogateBitmap>,
) -> ShortestPathParams<'a> {
    ShortestPathParams {
        src,
        dst,
        label_filter,
        max_depth,
        max_visited: DEFAULT_MAX_VISITED,
        frontier_bitmap,
    }
}

#[test]
fn shortest_path_direct() {
    let csr = chain_csr();
    let path = csr
        .shortest_path(path_params("a", "c", &["KNOWS"], 5, None), None)
        .unwrap();
    assert_eq!(path, vec!["a", "b", "c"]);
}

#[test]
fn shortest_path_takes_the_smallest_named_tie() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "z").unwrap();
    csr.add_edge("z", "L", "d").unwrap();
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "d").unwrap();
    let path = csr
        .shortest_path(path_params("a", "d", &[], 5, None), None)
        .unwrap();
    assert_eq!(path, vec!["a", "b", "d"]);
}

#[test]
fn shortest_path_over_a_long_chain() {
    let csr = long_chain_csr();
    let path = csr
        .shortest_path(path_params("n0", "n50", &["NEXT"], 100, None), None)
        .unwrap();
    assert_eq!(path.len(), 51);
    assert!(
        csr.shortest_path(path_params("n0", "n50", &["NEXT"], 49, None), None)
            .is_none()
    );
    assert!(
        csr.shortest_path(path_params("n0", "n50", &["NEXT"], 50, None), None)
            .is_some()
    );
}

#[test]
fn shortest_path_same_node() {
    let csr = chain_csr();
    let path = csr
        .shortest_path(path_params("a", "a", &[], 5, None), None)
        .unwrap();
    assert_eq!(path, vec!["a"]);
}

#[test]
fn shortest_path_unreachable() {
    let csr = chain_csr();
    let path = csr.shortest_path(path_params("d", "a", &["KNOWS"], 5, None), None);
    assert!(path.is_none());
}

#[test]
fn shortest_path_depth_limit() {
    let csr = chain_csr();
    let path = csr.shortest_path(path_params("a", "d", &["KNOWS"], 1, None), None);
    assert!(path.is_none());
}

#[test]
fn shortest_path_frontier_bitmap_blocks_intermediate() {
    use nodedb_types::{Surrogate, SurrogateBitmap};

    let mut csr = chain_csr();
    csr.set_node_surrogate("", "b", Surrogate::new(10));
    csr.set_node_surrogate("", "c", Surrogate::new(20));

    let mut bm = SurrogateBitmap::new();
    bm.insert(Surrogate::new(20));

    let path = csr.shortest_path(path_params("a", "c", &["KNOWS"], 5, Some(&bm)), None);
    assert!(path.is_none());
}

#[test]
fn the_frontier_bitmap_never_gates_the_endpoints() {
    use nodedb_types::{Surrogate, SurrogateBitmap};

    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "c").unwrap();
    csr.set_node_surrogate("", "a", Surrogate::new(1));
    csr.set_node_surrogate("", "c", Surrogate::new(3));
    let mut bm = SurrogateBitmap::new();
    bm.insert(Surrogate::new(99));

    let path = csr.shortest_path(path_params("a", "c", &[], 1, Some(&bm)), None);
    assert_eq!(path, Some(vec!["a".to_string(), "c".to_string()]));
}

fn params<'a>(labels: &'a [&'a str], depth: usize) -> ShortestPathParams<'a> {
    ShortestPathParams {
        src: "a",
        dst: "d",
        label_filter: labels,
        max_depth: depth,
        max_visited: DEFAULT_MAX_VISITED,
        frontier_bitmap: None,
    }
}

#[test]
fn dense_path_matches_any_listed_label() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "FIRST", "b").unwrap();
    csr.add_edge("b", "SECOND", "d").unwrap();
    assert_eq!(
        csr.shortest_path(params(&["FIRST", "SECOND"], 2), None),
        Some(vec!["a".into(), "b".into(), "d".into()])
    );
    assert!(
        csr.shortest_path(params(&["FIRST", "SECOND"], 1), None)
            .is_none()
    );
    assert!(csr.shortest_path(params(&["FIRST"], 2), None).is_none());
    assert!(csr.shortest_path(params(&["unknown"], 2), None).is_none());
    assert!(csr.shortest_path(params(&[], 2), None).is_some());
    assert!(
        csr.shortest_path(params(&["unknown", "FIRST", "SECOND"], 2), None)
            .is_some()
    );
    assert!(
        csr.shortest_path(params(&["FIRST", "SECOND"], 0), None)
            .is_none()
    );
}

#[test]
fn an_unknown_label_in_the_set_does_not_widen_it() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "FIRST", "b").unwrap();
    csr.add_edge("b", "SECOND", "d").unwrap();
    csr.add_edge("a", "OTHER", "d").unwrap();
    assert_eq!(
        csr.shortest_path(params(&["FIRST", "SECOND", "unknown"], 2), None),
        Some(vec!["a".into(), "b".into(), "d".into()])
    );
    assert!(
        csr.shortest_path(params(&["FIRST", "unknown"], 2), None)
            .is_none()
    );
    assert!(
        csr.shortest_path(params(&["unknown", "never"], 2), None)
            .is_none()
    );
}

#[test]
fn overlay_path_matches_labels_without_durable_ids() {
    let csr = CsrIndex::new(test_memory());
    let mut overlay = GraphOverlayDelta::new();
    overlay.stage_edge("a", "FIRST", "x");
    overlay.stage_edge("x", "SECOND", "d");
    assert_eq!(
        csr.shortest_path(params(&["FIRST", "SECOND"], 2), Some(&overlay)),
        Some(vec!["a".into(), "x".into(), "d".into()])
    );
    assert!(
        csr.shortest_path(params(&["FIRST", "SECOND"], 1), Some(&overlay))
            .is_none()
    );
    assert!(
        csr.shortest_path(params(&["unknown"], 2), Some(&overlay))
            .is_none()
    );
    assert!(
        csr.shortest_path(params(&["FIRST"], 2), Some(&overlay))
            .is_none()
    );
    assert!(csr.shortest_path(params(&[], 2), Some(&overlay)).is_some());
    assert!(
        csr.shortest_path(params(&["FIRST", "SECOND"], 0), Some(&overlay))
            .is_none()
    );
}

#[test]
fn mixed_labels_preserve_forward_and_backward_tombstones() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "FIRST", "b").unwrap();
    csr.add_edge("b", "SECOND", "d").unwrap();
    let labels = ["FIRST", "SECOND"];
    for (src, label, dst) in [("a", "FIRST", "b"), ("b", "SECOND", "d")] {
        let mut overlay = GraphOverlayDelta::new();
        overlay.stage_tombstone(src, label, dst);
        assert!(
            csr.shortest_path(params(&labels, 2), Some(&overlay))
                .is_none()
        );
    }
}

#[test]
fn odd_length_paths_count_every_edge() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "FIRST", "b").unwrap();
    csr.add_edge("b", "SECOND", "c").unwrap();
    csr.add_edge("c", "FIRST", "d").unwrap();
    let labels = ["FIRST", "SECOND"];
    assert!(csr.shortest_path(params(&labels, 2), None).is_none());
    assert_eq!(
        csr.shortest_path(params(&labels, 3), None),
        Some(vec!["a".into(), "b".into(), "c".into(), "d".into()])
    );

    let staged_csr = CsrIndex::new(test_memory());
    let mut overlay = GraphOverlayDelta::new();
    overlay.stage_edge("a", "FIRST", "b");
    overlay.stage_edge("b", "SECOND", "c");
    overlay.stage_edge("c", "FIRST", "d");
    assert!(
        staged_csr
            .shortest_path(params(&labels, 2), Some(&overlay))
            .is_none()
    );
    assert_eq!(
        staged_csr.shortest_path(params(&labels, 3), Some(&overlay)),
        Some(vec!["a".into(), "b".into(), "c".into(), "d".into()])
    );
}

#[test]
fn weighted_parallel_edges_pick_minimum_weight_path() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted_with_id("a", "R", "d", "slow", 10.0)
        .unwrap();
    csr.add_edge_weighted_with_id("a", "R", "d", "mid", 4.0)
        .unwrap();
    csr.add_edge_weighted_with_id("a", "R", "b", "r1", 1.5)
        .unwrap();
    csr.add_edge_weighted_with_id("b", "R", "d", "r2", 1.5)
        .unwrap();

    assert_eq!(
        csr.shortest_path(params(&["R"], 5), None),
        Some(vec!["a".into(), "b".into(), "d".into()])
    );
    assert_eq!(
        csr.shortest_path(params(&["R"], 1), None),
        Some(vec!["a".into(), "d".into()])
    );
}
