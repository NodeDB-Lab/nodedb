// SPDX-License-Identifier: BUSL-1.1

use super::continuation::{execute_continuation, execute_varlen_resume};
use super::core::MatchExecCtx;
use super::core::execute;
use super::core::triple::tests::{make_csr, make_sparse, props_for, s};
use super::expansion::{VarLenCaps, VarLenPattern, expand_variable_length};
use super::types::{BindingRow, ContinuationSeed, VarLenResume};
use crate::engine::graph::edge_store::Direction;

#[test]
fn varlen_resume_zerompk_round_trip() {
    let mut source_row = BindingRow::new();
    source_row.insert("a".to_string(), s("n0"));
    source_row.insert("x".to_string(), s("anchor"));
    let resume = VarLenResume {
        triple_idx: 2,
        source_row,
        frontier: vec![
            ("n3".to_string(), "n0->n1->n3".to_string()),
            ("n7".to_string(), "n0->n2->n7".to_string()),
            ("n11".to_string(), String::new()),
            ("n0".to_string(), "n0".to_string()),
        ],
        depth: 4,
    };

    let bytes = zerompk::to_msgpack_vec(&resume).expect("serialize VarLenResume");
    let decoded: VarLenResume = zerompk::from_msgpack(&bytes).expect("deserialize VarLenResume");
    assert_eq!(decoded, resume);
}

#[test]
fn varlen_resume_handler_union_equals_uncapped_match() {
    let edges: Vec<(String, String, String)> = (0..6)
        .map(|i| (format!("n{i}"), "l".to_string(), format!("n{}", i + 1)))
        .collect();
    let edge_refs: Vec<(&str, &str, &str)> = edges
        .iter()
        .map(|(s, l, d)| (s.as_str(), l.as_str(), d.as_str()))
        .collect();
    let (csr, store, _dir) = make_csr(&edge_refs);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);

    let query =
        super::super::compiler::parse("MATCH (a)-[:l*1..6]->(b) WHERE a = 'n0' RETURN a, b")
            .unwrap();

    let full_b: std::collections::HashSet<String> = execute(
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
    .unwrap()
    .rows
    .into_iter()
    .filter_map(|r| r["b"].as_str().map(str::to_string))
    .collect();
    assert_eq!(full_b.len(), 6);

    let src = csr.node_id_raw("n0").unwrap();
    let pat = VarLenPattern {
        label_filter: Some("l"),
        direction: Direction::Out,
        min_hops: 1,
        max_hops: 6,
        want_path: false,
        collection_filter: super::expansion::CollectionFilter::Unscoped,
    };
    let caps = VarLenCaps {
        max_results: 2,
        max_frontier: usize::MAX,
    };
    let first = expand_variable_length(&csr, src, &pat, caps, None);
    let cursor = first.cursor.clone().expect("low cap must truncate");

    let mut source_row = BindingRow::new();
    source_row.insert("a".to_string(), s("n0"));

    let mut union_b: std::collections::HashSet<String> = first
        .results
        .iter()
        .map(|(dst, _)| csr.node_name_raw(*dst).to_string())
        .collect();

    let mut next = Some(VarLenResume {
        triple_idx: 0,
        source_row: source_row.clone(),
        frontier: cursor.frontier,
        depth: cursor.depth,
    });
    while let Some(resume) = next.take() {
        let outcome = execute_varlen_resume(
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
            resume,
        )
        .unwrap();
        for row in &outcome.rows {
            assert_eq!(row["a"], s("n0"));
            union_b.extend(row["b"].as_str().map(str::to_string));
        }
        next = outcome.truncation.into_iter().next().map(|t| VarLenResume {
            triple_idx: 0,
            source_row: source_row.clone(),
            frontier: t.frontier,
            depth: t.depth,
        });
    }

    assert_eq!(union_b, full_b);
}

#[test]
fn continuation_resumes_tail_with_seed_bindings() {
    let (csr, store, _dir) = make_csr(&[("root", "E", "mid"), ("mid", "E", "leaf")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query =
        super::super::compiler::parse("MATCH (x)-[:E]->(y)-[:E]->(z) RETURN x, y, z").unwrap();

    let mut seed = BindingRow::new();
    seed.insert("x".to_string(), s("root"));
    seed.insert("y".to_string(), s("mid"));

    let outcome = execute_continuation(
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
        ContinuationSeed {
            triple_idx: 1,
            seed_row: seed,
        },
    )
    .unwrap();

    assert_eq!(outcome.rows.len(), 1);
    assert_eq!(outcome.rows[0]["x"], s("root"));
    assert_eq!(outcome.rows[0]["y"], s("mid"));
    assert_eq!(outcome.rows[0]["z"], s("leaf"));
    assert!(outcome.unresolved_frontier.is_empty());
}

#[test]
fn continuation_no_matching_tail_edge_is_empty() {
    let (csr, store, _dir) = make_csr(&[("root", "E", "mid")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query =
        super::super::compiler::parse("MATCH (x)-[:E]->(y)-[:E]->(z) RETURN x, y, z").unwrap();

    let mut seed = BindingRow::new();
    seed.insert("x".to_string(), s("root"));
    seed.insert("y".to_string(), s("mid"));

    let outcome = execute_continuation(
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
        ContinuationSeed {
            triple_idx: 1,
            seed_row: seed,
        },
    )
    .unwrap();

    assert!(outcome.rows.is_empty());
}

#[test]
fn full_execute_unchanged_after_refactor() {
    let (csr, store, _dir) = make_csr(&[("root", "E", "mid"), ("mid", "E", "leaf")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = super::super::compiler::parse(
        "MATCH (x)-[:E]->(y)-[:E]->(z) WHERE x = 'root' RETURN x, y, z",
    )
    .unwrap();
    let rows = execute(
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
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["x"], s("root"));
    assert_eq!(rows[0]["y"], s("mid"));
    assert_eq!(rows[0]["z"], s("leaf"));
}
