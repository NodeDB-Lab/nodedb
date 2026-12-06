// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashSet;

use super::expansion::{
    self, CollectionFilter, VarLenCaps, VarLenCursor, VarLenExpansion, VarLenPattern,
};
use super::types::{BindingRow, ExecutionState};
use super::varlen_named::*;
use crate::engine::graph::csr::{CsrIndex, Direction, GraphOverlayDelta};
use crate::engine::graph::test_support::test_scoped_memory;

fn pattern(label: &str, min: usize, max: usize) -> VarLenPattern<'_> {
    VarLenPattern {
        label_filter: Some(label),
        direction: Direction::Out,
        min_hops: min,
        max_hops: max,
        want_path: false,
        collection_filter: CollectionFilter::Unscoped,
    }
}

fn name_set(exp: &VarLenExpansion, csr: &CsrIndex) -> HashSet<String> {
    exp.named_results
        .iter()
        .map(|(b, _)| match b {
            NameOrId::Id(id) => csr.node_name_raw(*id).to_string(),
            NameOrId::Name(n) => n.clone(),
        })
        .collect()
}

#[test]
fn staged_edge_traversed_by_name() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "R", "b").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("b", "R", "c");

    let src = csr.node_id_raw("a").unwrap();
    let exp = expand_named(&csr, src, &pattern("R", 1, 3), VarLenCaps::default(), &ov);

    let names = name_set(&exp, &csr);
    assert!(names.contains("b"));
    assert!(names.contains("c"));
    assert!(
        exp.named_results
            .iter()
            .any(|(b, _)| *b == NameOrId::Name("c".to_string()))
    );
}

#[test]
fn named_resume_union_equals_uncapped() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..3 {
        csr.add_edge(&format!("n{i}"), "R", &format!("n{}", i + 1))
            .unwrap();
    }
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("n3", "R", "n4");
    ov.stage_edge("n4", "R", "n5");

    let src = csr.node_id_raw("n0").unwrap();
    let pat = pattern("R", 1, 6);

    let uncapped = expand_named(&csr, src, &pat, VarLenCaps::default(), &ov);
    assert!(uncapped.cursor.is_none());
    let full = name_set(&uncapped, &csr);

    let caps = VarLenCaps {
        max_results: 2,
        max_frontier: usize::MAX,
    };
    let first = expand_named(&csr, src, &pat, caps, &ov);
    let mut union = name_set(&first, &csr);
    let mut next = first.cursor;
    while let Some(c) = next {
        let resumed = resume_named(&csr, &c, &pat, caps, &ov);
        union.extend(name_set(&resumed, &csr));
        next = resumed.cursor;
    }

    assert_eq!(union, full);
    assert!(full.contains("n5"));
}

#[test]
fn named_resume_foreign_core_skips_unowned() {
    let csr = CsrIndex::new(test_scoped_memory());
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("local_only", "R", "x");

    let cursor = VarLenCursor {
        frontier: vec![
            ("foreign_a".to_string(), "s->foreign_a".to_string()),
            ("foreign_b".to_string(), "s->foreign_b".to_string()),
        ],
        depth: 2,
    };
    let resumed = resume_named(
        &csr,
        &cursor,
        &pattern("R", 1, 6),
        VarLenCaps::default(),
        &ov,
    );
    assert!(resumed.named_results.is_empty());
    assert!(resumed.boundary.is_empty());
}

#[test]
fn boundary_node_captured_and_recorded() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "R", "b").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("unrelated_src", "R", "unrelated_dst");

    let src = csr.node_id_raw("a").unwrap();
    let exp = expand_named(&csr, src, &pattern("R", 1, 4), VarLenCaps::default(), &ov);
    assert!(exp.boundary.iter().any(|(n, _, _)| n == "b"));

    let pred = |n: &str| n == "b";
    let mut state = ExecutionState::new(Some(&pred), VarLenCaps::default());
    let mut source_row = BindingRow::new();
    source_row.insert("a".to_string(), nodedb_types::Value::String("a".into()));
    record_boundary_resumes(&mut state, 0, &source_row, &exp.boundary);
    assert!(state.truncated());
}

#[test]
fn boundary_not_captured_with_staged_out_edge() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "R", "b").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("b", "R", "c");

    let src = csr.node_id_raw("a").unwrap();
    let exp = expand_named(&csr, src, &pattern("R", 1, 4), VarLenCaps::default(), &ov);
    assert!(!exp.boundary.iter().any(|(n, _, _)| n == "b"));
    assert!(exp.boundary.iter().any(|(n, _, _)| n == "c"));
}

#[test]
fn two_anchor_named_expansion() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "R", "b").unwrap();
    csr.add_edge("p", "R", "q").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("b", "R", "c");
    ov.stage_edge("q", "R", "r");

    let a = csr.node_id_raw("a").unwrap();
    let p = csr.node_id_raw("p").unwrap();
    let pat = pattern("R", 1, 3);

    let from_a = name_set(
        &expand_named(&csr, a, &pat, VarLenCaps::default(), &ov),
        &csr,
    );
    let from_p = name_set(
        &expand_named(&csr, p, &pat, VarLenCaps::default(), &ov),
        &csr,
    );

    assert_eq!(
        from_a,
        ["b", "c"]
            .into_iter()
            .map(String::from)
            .collect::<HashSet<String>>()
    );
    assert_eq!(
        from_p,
        ["q", "r"]
            .into_iter()
            .map(String::from)
            .collect::<HashSet<String>>()
    );
}

fn merged(
    csr: &CsrIndex,
    ov: &GraphOverlayDelta,
    node: &str,
    direction: Direction,
) -> Vec<(String, String)> {
    let mut rows = merge_neighbors_named(
        csr,
        node,
        csr.node_id_raw(node),
        Some("R"),
        direction,
        CollectionFilter::Unscoped,
        ov,
    );
    rows.sort();
    rows
}

fn row(node: &str) -> (String, String) {
    ("R".to_string(), node.to_string())
}

#[test]
fn both_merges_a_self_loop_once_and_keeps_a_staged_reverse_edge() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "R", "a").unwrap();
    csr.add_edge("a", "R", "b").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("s", "R", "s");
    ov.stage_edge("b", "R", "a");
    ov.stage_edge("a", "R", "a");

    assert_eq!(
        merged(&csr, &ov, "a", Direction::Both),
        vec![row("a"), row("b"), row("b")]
    );
    assert_eq!(merged(&csr, &ov, "s", Direction::Both), vec![row("s")]);
    assert_eq!(
        merged(&csr, &ov, "a", Direction::In),
        vec![row("a"), row("b")]
    );

    let a = csr.node_id_raw("a").unwrap();
    let mut durable: Vec<u32> = expansion::collect_neighbors(
        &csr,
        a,
        Some("R"),
        Direction::Both,
        CollectionFilter::Unscoped,
    )
    .into_iter()
    .map(|(_, other)| other)
    .collect();
    durable.sort_unstable();
    assert_eq!(durable, vec![a, csr.node_id_raw("b").unwrap()]);

    let mut gone = GraphOverlayDelta::new();
    gone.stage_tombstone("a", "R", "a");
    assert_eq!(merged(&csr, &gone, "a", Direction::Both), vec![row("b")]);
}

#[test]
fn parallel_edges_merge_by_edge_id_and_honor_targeted_tombstone() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge_with_id("a", "BUYS", "b", "p1").unwrap();
    csr.add_edge_with_id("a", "BUYS", "b", "p2").unwrap();

    let mut ov = GraphOverlayDelta::new();
    // Staged update of p1 (tombstones durable p1, adds staged p1) plus new p3.
    ov.stage_tombstone_with_id("a", "BUYS", "b", "p1");
    ov.stage_edge_with_id("a", "BUYS", "b", "p1", 10.0);
    ov.stage_edge_with_id("a", "BUYS", "b", "p3", 2.0);
    // Targeted tombstone of durable p2 leaves nothing for p2.
    ov.stage_tombstone_with_id("a", "BUYS", "b", "p2");

    let mut neighbors: Vec<String> = merge_neighbors_oriented(
        &csr,
        "a",
        csr.node_id_raw("a"),
        Some("BUYS"),
        Direction::Out,
        CollectionFilter::Unscoped,
        &ov,
    )
    .into_iter()
    .map(|n| n.edge_id)
    .collect();
    neighbors.sort();
    assert_eq!(neighbors, vec!["p1", "p3"]);

    // Without tombstone on p2, durable p2 + staged p3 both coexist cleanly.
    let mut ov2 = GraphOverlayDelta::new();
    ov2.stage_edge_with_id("a", "BUYS", "b", "p3", 1.0);
    let mut all_ids: Vec<String> = merge_neighbors_oriented(
        &csr,
        "a",
        csr.node_id_raw("a"),
        Some("BUYS"),
        Direction::Out,
        CollectionFilter::Unscoped,
        &ov2,
    )
    .into_iter()
    .map(|n| n.edge_id)
    .collect();
    all_ids.sort();
    assert_eq!(all_ids, vec!["p1", "p2", "p3"]);
}
