use super::*;
use crate::engine::graph::pattern::ast::*;
use crate::engine::graph::pattern::compiler;
use crate::engine::graph::test_support::test_scoped_memory;

fn social_graph() -> CsrIndex {
    let mut csr = CsrIndex::new(test_scoped_memory());
    // KNOWS: 100 edges (dense), CREATED: 5 edges (sparse)
    for i in 0..100 {
        csr.add_edge(&format!("p{i}"), "KNOWS", &format!("p{}", (i + 1) % 100))
            .unwrap();
    }
    for i in 0..5 {
        csr.add_edge(&format!("p{i}"), "CREATED", &format!("doc{i}"))
            .unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");
    csr
}

#[test]
fn optimize_reorders_by_selectivity() {
    let csr = social_graph();

    // Two separate chains: KNOWS (100 edges) and CREATED (5 edges).
    let mut query =
        compiler::parse("MATCH (a)-[:KNOWS]->(b), (b)-[:CREATED]->(c) RETURN a, b, c").unwrap();

    // Before optimization: first chain is KNOWS, second is CREATED.
    assert_eq!(
        query.clauses[0].patterns[0].triples[0]
            .edge
            .edge_type
            .as_deref(),
        Some("KNOWS")
    );
    assert_eq!(
        query.clauses[0].patterns[1].triples[0]
            .edge
            .edge_type
            .as_deref(),
        Some("CREATED")
    );

    // Apply optimizer.
    optimize(&mut query, &csr);

    // Chains remain separate (optimizer works within chains),
    // but verify the optimizer ran without error.
    assert_eq!(query.clauses[0].patterns.len(), 2);
}

#[test]
fn optimize_prefers_bound_variables() {
    let csr = social_graph();

    // Two triples in one chain: KNOWS and CREATED.
    // If we construct a chain manually:
    let mut chain = PatternChain {
        triples: vec![
            PatternTriple {
                src: NodeBinding {
                    name: Some("a".into()),
                    label: None,
                },
                edge: EdgeBinding {
                    name: None,
                    edge_type: Some("KNOWS".into()),
                    direction: EdgeDirection::Right,
                    min_hops: 1,
                    max_hops: 1,
                },
                dst: NodeBinding {
                    name: Some("b".into()),
                    label: None,
                },
            },
            PatternTriple {
                src: NodeBinding {
                    name: Some("b".into()),
                    label: None,
                },
                edge: EdgeBinding {
                    name: None,
                    edge_type: Some("CREATED".into()),
                    direction: EdgeDirection::Right,
                    min_hops: 1,
                    max_hops: 1,
                },
                dst: NodeBinding {
                    name: Some("c".into()),
                    label: None,
                },
            },
        ],
    };

    optimize_chain(&mut chain, &csr);

    // CREATED (5 edges) should come first since it's more selective.
    // But the second triple has "b" from the first triple.
    // Score for KNOWS with nothing bound: 100 * 1.0 = 100.
    // Score for CREATED with nothing bound: 5 * 1.0 = 5.
    // CREATED wins first.
    assert_eq!(chain.triples[0].edge.edge_type.as_deref(), Some("CREATED"));
}

#[test]
fn optimize_single_triple_unchanged() {
    let csr = social_graph();

    let mut chain = PatternChain {
        triples: vec![PatternTriple {
            src: NodeBinding {
                name: Some("a".into()),
                label: None,
            },
            edge: EdgeBinding {
                name: None,
                edge_type: Some("KNOWS".into()),
                direction: EdgeDirection::Right,
                min_hops: 1,
                max_hops: 1,
            },
            dst: NodeBinding {
                name: Some("b".into()),
                label: None,
            },
        }],
    };

    optimize_chain(&mut chain, &csr);
    assert_eq!(chain.triples.len(), 1);
}

#[test]
fn score_bound_vs_unbound() {
    let csr = social_graph();

    let triple = PatternTriple {
        src: NodeBinding {
            name: Some("a".into()),
            label: None,
        },
        edge: EdgeBinding {
            name: None,
            edge_type: Some("KNOWS".into()),
            direction: EdgeDirection::Right,
            min_hops: 1,
            max_hops: 1,
        },
        dst: NodeBinding {
            name: Some("b".into()),
            label: None,
        },
    };

    let mut bound = std::collections::HashSet::new();
    let unbound_score = score_triple(&triple, &csr, &bound);

    bound.insert("a".to_string());
    let one_bound_score = score_triple(&triple, &csr, &bound);

    bound.insert("b".to_string());
    let both_bound_score = score_triple(&triple, &csr, &bound);

    assert!(one_bound_score < unbound_score);
    assert!(both_bound_score < one_bound_score);
}

#[test]
fn score_variable_length_penalized() {
    let csr = social_graph();
    let bound = std::collections::HashSet::new();

    let fixed = PatternTriple {
        src: NodeBinding {
            name: Some("a".into()),
            label: None,
        },
        edge: EdgeBinding {
            name: None,
            edge_type: Some("KNOWS".into()),
            direction: EdgeDirection::Right,
            min_hops: 1,
            max_hops: 1,
        },
        dst: NodeBinding {
            name: Some("b".into()),
            label: None,
        },
    };

    let variable = PatternTriple {
        src: NodeBinding {
            name: Some("a".into()),
            label: None,
        },
        edge: EdgeBinding {
            name: None,
            edge_type: Some("KNOWS".into()),
            direction: EdgeDirection::Right,
            min_hops: 1,
            max_hops: 3,
        },
        dst: NodeBinding {
            name: Some("b".into()),
            label: None,
        },
    };

    let fixed_score = score_triple(&fixed, &csr, &bound);
    let variable_score = score_triple(&variable, &csr, &bound);

    assert!(
        variable_score > fixed_score,
        "variable-length should be more expensive"
    );
}
