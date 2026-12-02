// SPDX-License-Identifier: BUSL-1.1

//! A chain with an unnamed middle node continues from the node the first
//! triple reached, and keeps one row for each middle node.

use super::core::triple::tests::{make_csr, make_sparse, props_for};
use super::core::{MatchExecCtx, execute};
use super::expansion::VarLenCaps;
use crate::engine::graph::pattern::compiler::parse;
use nodedb_types::Value;

fn run(sql: &str) -> Vec<Vec<String>> {
    let (csr, store, _dir) = make_csr(&[
        ("a", "k", "x"),
        ("a", "k", "y"),
        ("x", "k", "c"),
        ("y", "k", "c"),
        ("q", "k", "w"),
    ]);
    let (sparse, _sparse_dir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse(sql).expect("parse MATCH");
    let outcome = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .expect("execute MATCH");
    let mut rows: Vec<Vec<String>> = super::finish_match_rows(&query, outcome.rows)
        .expect("finish rows")
        .into_iter()
        .map(|row| {
            let mut cells: Vec<(String, String)> = row
                .into_iter()
                .map(|(key, value)| match value {
                    Value::String(text) => (key, text),
                    other => (key, format!("{other:?}")),
                })
                .collect();
            cells.sort();
            cells.into_iter().map(|(_, text)| text).collect()
        })
        .collect();
    rows.sort();
    rows
}

#[test]
fn an_unnamed_middle_node_continues_from_the_first_destination() {
    let rows = run("MATCH (a)-[:k]->()-[:k]->(c) WHERE a = 'a' RETURN a, c");
    assert_eq!(rows, vec![vec!["a", "c"], vec!["a", "c"]]);
}

#[test]
fn an_unnamed_middle_node_matches_the_named_form() {
    let named = run("MATCH (a)-[:k]->(m)-[:k]->(c) WHERE a = 'a' RETURN a, c");
    let unnamed = run("MATCH (a)-[:k]->()-[:k]->(c) WHERE a = 'a' RETURN a, c");
    assert_eq!(named, unnamed);
}

#[test]
fn an_unnamed_middle_node_does_not_reach_an_unrelated_edge() {
    let rows = run("MATCH (a)-[:k]->()-[:k]->(c) RETURN a, c");
    assert!(
        rows.iter().all(|r| r[1] == "c"),
        "only c is two hops from a, and w hangs off q: {rows:?}"
    );
}

#[test]
fn the_compiler_name_never_reaches_a_row() {
    let rows = run("MATCH (a)-[:k]->()-[:k]->(c) WHERE a = 'a'");
    assert!(
        rows.iter().all(|r| r.len() == 2),
        "a row carries a and c only: {rows:?}"
    );
}
