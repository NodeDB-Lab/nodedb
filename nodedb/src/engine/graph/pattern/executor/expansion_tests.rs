// SPDX-License-Identifier: BUSL-1.1

use super::expansion::*;
use crate::engine::graph::csr::CsrIndex;
use crate::engine::graph::edge_store::Direction;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn variable_length_expansion_dedups_nodes_across_paths() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    let nodes = ["a", "b", "c", "d", "e", "f"];
    for &src in &nodes {
        for &dst in &nodes {
            if src != dst {
                csr.add_edge(src, "l", dst).unwrap();
            }
        }
    }

    let expansion = expand_variable_length(
        &csr,
        csr.node_id_raw("a").unwrap(),
        &VarLenPattern {
            label_filter: Some("l"),
            direction: Direction::Out,
            min_hops: 1,
            max_hops: 8,
            want_path: false,
            collection_filter: CollectionFilter::Unscoped,
        },
        VarLenCaps::default(),
        None,
    );
    let results = expansion.results;

    let distinct_dsts: std::collections::HashSet<u32> = results.iter().map(|(d, _)| *d).collect();
    assert!(
        distinct_dsts.len() <= nodes.len(),
        "distinct dst count must be <= |V| ({}); got {}",
        nodes.len(),
        distinct_dsts.len()
    );

    assert!(
        results.len() <= nodes.len() * 8,
        "variable-length expansion must not allocate b^d paths; got {} results",
        results.len(),
    );
}

#[test]
fn variable_length_expansion_includes_source_at_zero_hops() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "l", "b").unwrap();
    csr.add_edge("b", "l", "c").unwrap();

    let expansion = expand_variable_length(
        &csr,
        csr.node_id_raw("a").unwrap(),
        &VarLenPattern {
            label_filter: Some("l"),
            direction: Direction::Out,
            min_hops: 0,
            max_hops: 2,
            want_path: false,
            collection_filter: CollectionFilter::Unscoped,
        },
        VarLenCaps::default(),
        None,
    );
    let results = expansion.results;

    let dsts: std::collections::HashSet<u32> = results.iter().map(|(d, _)| *d).collect();
    assert!(
        dsts.contains(&csr.node_id_raw("a").unwrap()),
        "*0..k must include the source node at depth 0; got dsts {dsts:?}"
    );
}

#[test]
fn variable_length_expansion_exact_length_returns_only_that_depth() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "l", "b").unwrap();
    csr.add_edge("b", "l", "c").unwrap();
    csr.add_edge("c", "l", "d").unwrap();

    let expansion = expand_variable_length(
        &csr,
        csr.node_id_raw("a").unwrap(),
        &VarLenPattern {
            label_filter: Some("l"),
            direction: Direction::Out,
            min_hops: 2,
            max_hops: 2,
            want_path: false,
            collection_filter: CollectionFilter::Unscoped,
        },
        VarLenCaps::default(),
        None,
    );
    let results = expansion.results;

    let dsts: std::collections::HashSet<u32> = results.iter().map(|(d, _)| *d).collect();
    let c = csr.node_id_raw("c").unwrap();
    let expected: std::collections::HashSet<u32> = [c].into_iter().collect();
    assert_eq!(dsts, expected);
}

#[test]
fn variable_length_expansion_caps_frontier_per_hop() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    const LEAVES: usize = 5_000;
    for i in 0..LEAVES {
        csr.add_edge("root", "l", &format!("leaf_{i}")).unwrap();
    }

    let expansion = expand_variable_length(
        &csr,
        csr.node_id_raw("root").unwrap(),
        &VarLenPattern {
            label_filter: Some("l"),
            direction: Direction::Out,
            min_hops: 1,
            max_hops: 5,
            want_path: false,
            collection_filter: CollectionFilter::Unscoped,
        },
        VarLenCaps::default(),
        None,
    );
    assert!(expansion.results.len() <= LEAVES);
}

fn make_chain(len: usize) -> CsrIndex {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..len {
        csr.add_edge(&format!("n{i}"), "l", &format!("n{}", i + 1))
            .unwrap();
    }
    csr
}

fn dst_set(results: &[(u32, String)]) -> std::collections::HashSet<u32> {
    results.iter().map(|(d, _)| *d).collect()
}

#[test]
fn varlen_resume_union_equals_uncapped_pass() {
    let csr = make_chain(6);
    let src = csr.node_id_raw("n0").unwrap();

    let pat = VarLenPattern {
        label_filter: Some("l"),
        direction: Direction::Out,
        min_hops: 1,
        max_hops: 6,
        want_path: false,
        collection_filter: CollectionFilter::Unscoped,
    };
    let uncapped = expand_variable_length(&csr, src, &pat, VarLenCaps::default(), None);
    assert!(uncapped.cursor.is_none());
    let full = dst_set(&uncapped.results);

    let caps = VarLenCaps {
        max_results: 2,
        max_frontier: usize::MAX,
    };
    let first = expand_variable_length(&csr, src, &pat, caps, None);
    let cursor = first.cursor.clone().expect("low cap must produce cursor");
    assert!(cursor.depth >= 2);

    let mut union: std::collections::HashSet<u32> = dst_set(&first.results);
    let mut next = Some(cursor);
    while let Some(c) = next {
        let resumed = resume_variable_length(&csr, &c, &pat, caps, None);
        union.extend(dst_set(&resumed.results));
        next = resumed.cursor;
    }

    assert_eq!(union, full);
}

#[test]
fn varlen_no_truncation_path_unchanged() {
    let csr = make_chain(3);
    let src = csr.node_id_raw("n0").unwrap();
    let expansion = expand_variable_length(
        &csr,
        src,
        &VarLenPattern {
            label_filter: Some("l"),
            direction: Direction::Out,
            min_hops: 1,
            max_hops: 3,
            want_path: false,
            collection_filter: CollectionFilter::Unscoped,
        },
        VarLenCaps::default(),
        None,
    );
    assert!(expansion.cursor.is_none());
    let dsts = dst_set(&expansion.results);
    let expected: std::collections::HashSet<u32> = ["n1", "n2", "n3"]
        .iter()
        .map(|n| csr.node_id_raw(n).unwrap())
        .collect();
    assert_eq!(dsts, expected);
}

#[test]
fn varlen_resume_honors_depth_bound() {
    let csr = make_chain(3);
    let src = csr.node_id_raw("n0").unwrap();
    let n3 = csr.node_id_raw("n3").unwrap();

    let caps = VarLenCaps {
        max_results: 1,
        max_frontier: usize::MAX,
    };
    let pat = VarLenPattern {
        label_filter: Some("l"),
        direction: Direction::Out,
        min_hops: 1,
        max_hops: 2,
        want_path: false,
        collection_filter: CollectionFilter::Unscoped,
    };
    let first = expand_variable_length(&csr, src, &pat, caps, None);
    let cursor = first.cursor.clone().expect("cap=1 must truncate");

    let resumed = resume_variable_length(&csr, &cursor, &pat, caps, None);

    let mut union = dst_set(&first.results);
    union.extend(dst_set(&resumed.results));

    assert!(!union.contains(&n3));
    let expected: std::collections::HashSet<u32> = ["n1", "n2"]
        .iter()
        .map(|n| csr.node_id_raw(n).unwrap())
        .collect();
    assert_eq!(union, expected);
}

fn path_set(results: &[(u32, String)]) -> std::collections::HashSet<String> {
    results.iter().map(|(_, p)| p.clone()).collect()
}

#[test]
fn varlen_resume_want_path_strings_are_full_paths() {
    let csr = make_chain(6);
    let src = csr.node_id_raw("n0").unwrap();

    let pat = VarLenPattern {
        label_filter: Some("l"),
        direction: Direction::Out,
        min_hops: 1,
        max_hops: 6,
        want_path: true,
        collection_filter: CollectionFilter::Unscoped,
    };

    let uncapped = expand_variable_length(&csr, src, &pat, VarLenCaps::default(), None);
    assert!(uncapped.cursor.is_none());
    let full_paths = path_set(&uncapped.results);
    assert!(full_paths.contains("n0->n1->n2->n3->n4->n5->n6"));

    let caps = VarLenCaps {
        max_results: 2,
        max_frontier: usize::MAX,
    };
    let first = expand_variable_length(&csr, src, &pat, caps, None);
    let cursor = first.cursor.clone().expect("low cap must truncate");

    let mut union: std::collections::HashSet<String> = path_set(&first.results);
    let mut next = Some(cursor);
    while let Some(c) = next {
        let resumed = resume_variable_length(&csr, &c, &pat, caps, None);
        union.extend(path_set(&resumed.results));
        next = resumed.cursor;
    }

    assert_eq!(union, full_paths);
}

#[test]
fn varlen_resume_skips_unowned_names_yields_empty() {
    let csr = make_chain(6);
    let pat = VarLenPattern {
        label_filter: Some("l"),
        direction: Direction::Out,
        min_hops: 1,
        max_hops: 6,
        want_path: false,
        collection_filter: CollectionFilter::Unscoped,
    };
    let cursor = VarLenCursor {
        frontier: vec![
            ("foreign_a".to_string(), "src->foreign_a".to_string()),
            ("foreign_b".to_string(), "src->foreign_b".to_string()),
        ],
        depth: 2,
    };

    let resumed = resume_variable_length(&csr, &cursor, &pat, VarLenCaps::default(), None);

    assert!(resumed.results.is_empty());
    assert!(resumed.cursor.is_none());
}

#[test]
fn varlen_resume_resolves_owned_names() {
    let csr = make_chain(6);
    let pat = VarLenPattern {
        label_filter: Some("l"),
        direction: Direction::Out,
        min_hops: 1,
        max_hops: 6,
        want_path: false,
        collection_filter: CollectionFilter::Unscoped,
    };
    let cursor = VarLenCursor {
        frontier: vec![("n1".to_string(), "n0->n1".to_string())],
        depth: 2,
    };

    let resumed = resume_variable_length(&csr, &cursor, &pat, VarLenCaps::default(), None);

    let dsts = dst_set(&resumed.results);
    let expected: std::collections::HashSet<u32> = ["n2", "n3", "n4", "n5", "n6"]
        .iter()
        .map(|n| csr.node_id_raw(n).unwrap())
        .collect();
    assert_eq!(dsts, expected);
}
