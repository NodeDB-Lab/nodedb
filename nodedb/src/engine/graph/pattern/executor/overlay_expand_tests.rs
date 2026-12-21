use super::*;
use crate::engine::graph::pattern::ast::{EdgeBinding, EdgeDirection};
use crate::engine::graph::test_support::test_scoped_memory;
use nodedb_types::Value;

fn triple(src: Option<&str>, label: &str, dst: Option<&str>) -> PatternTriple {
    PatternTriple {
        src: NodeBinding {
            name: src.map(str::to_string),
            label: None,
        },
        edge: EdgeBinding {
            name: None,
            edge_type: Some(label.to_string()),
            direction: EdgeDirection::Right,
            min_hops: 1,
            max_hops: 1,
        },
        dst: NodeBinding {
            name: dst.map(str::to_string),
            label: None,
        },
    }
}

fn state() -> ExecutionState<'static> {
    ExecutionState::new(None, super::super::expansion::VarLenCaps::default())
}

/// A staged PUT is unioned with durable neighbours: a bound source `a` with
/// a durable `a->b` edge and a staged `a->c` edge yields both destinations.
#[test]
fn staged_put_unions_with_durable_neighbours() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("a", "KNOWS", "c");

    let mut row = BindingRow::new();
    row.insert("a".to_string(), Value::String("a".into()));
    // `(a)-[:KNOWS]->(y)` with `y` a free variable: both the durable `b` and
    // the staged `c` bind to `y`.
    let mut st = state();
    let rows = expand_triple_overlay(
        &triple(Some("a"), "KNOWS", Some("y")),
        0,
        &csr,
        &row,
        &mut st,
        None,
        &ov,
    )
    .expect("expand");
    let dsts: std::collections::HashSet<&str> =
        rows.iter().filter_map(|r| r["y"].as_str()).collect();
    assert_eq!(
        dsts,
        ["b", "c"]
            .into_iter()
            .collect::<std::collections::HashSet<_>>()
    );
}

/// A staged tombstone hides a durable edge.
#[test]
fn staged_tombstone_hides_durable_edge() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    let mut ov = GraphOverlayDelta::new();
    ov.stage_tombstone("a", "KNOWS", "b");

    let mut row = BindingRow::new();
    row.insert("a".to_string(), Value::String("a".into()));
    let mut st = state();
    let rows = expand_triple_overlay(
        &triple(Some("a"), "KNOWS", Some("x")),
        0,
        &csr,
        &row,
        &mut st,
        None,
        &ov,
    )
    .expect("expand");
    assert!(rows.is_empty(), "tombstoned edge must not expand");
}

/// A staged-only intermediate node (no CSR id) can be a bound source and
/// expand its own staged edge.
#[test]
fn staged_only_node_expands_as_source() {
    let csr = CsrIndex::new(test_scoped_memory()); // no durable nodes at all
    let mut ov = GraphOverlayDelta::new();
    ov.stage_edge("x", "KNOWS", "y");

    let mut row = BindingRow::new();
    row.insert("m".to_string(), Value::String("x".into()));
    let mut st = state();
    let rows = expand_triple_overlay(
        &triple(Some("m"), "KNOWS", Some("n")),
        0,
        &csr,
        &row,
        &mut st,
        None,
        &ov,
    )
    .expect("expand");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["n"], Value::String("y".into()));
}
