// SPDX-License-Identifier: BUSL-1.1

use super::ast::*;

#[test]
fn edge_binding_fixed_length() {
    let e = EdgeBinding {
        name: None,
        edge_type: Some("KNOWS".into()),
        direction: EdgeDirection::Right,
        min_hops: 1,
        max_hops: 1,
    };
    assert!(!e.is_variable_length());
}

#[test]
fn edge_binding_variable_length() {
    let e = EdgeBinding {
        name: None,
        edge_type: Some("KNOWS".into()),
        direction: EdgeDirection::Right,
        min_hops: 1,
        max_hops: 3,
    };
    assert!(e.is_variable_length());
}

#[test]
fn bound_names_extraction() {
    let query = MatchQuery {
        clauses: vec![MatchClause {
            patterns: vec![PatternChain {
                triples: vec![PatternTriple {
                    src: NodeBinding {
                        name: Some("a".into()),
                        label: Some("Person".into()),
                    },
                    edge: EdgeBinding {
                        name: Some("r".into()),
                        edge_type: Some("KNOWS".into()),
                        direction: EdgeDirection::Right,
                        min_hops: 1,
                        max_hops: 1,
                    },
                    dst: NodeBinding {
                        name: Some("b".into()),
                        label: Some("Person".into()),
                    },
                }],
            }],
            optional: false,
        }],
        where_predicates: vec![],
        return_columns: vec![],
        distinct: false,
        limit: None,
        offset: None,
        order_by: vec![],
        collection: None,
    };

    assert_eq!(query.bound_node_names(), vec!["a", "b"]);
    assert_eq!(query.bound_edge_names(), vec!["r"]);
}

#[test]
fn edge_direction_to_csr() {
    assert_eq!(
        EdgeDirection::Right.to_csr_direction(),
        crate::engine::graph::edge_store::Direction::Out
    );
    assert_eq!(
        EdgeDirection::Left.to_csr_direction(),
        crate::engine::graph::edge_store::Direction::In
    );
}

#[test]
fn parse_id_call_recognizes_valid_calls() {
    assert_eq!(parse_id_call("id(r)"), Some("r"));
    assert_eq!(parse_id_call("  ID ( r1 ) "), Some("r1"));
    assert_eq!(parse_id_call("id(ﬀﬀ)"), Some("ﬀﬀ"));
    assert_eq!(parse_id_call("id()"), None);
    assert_eq!(parse_id_call("id(r.price)"), None);
    assert_eq!(parse_id_call("id(r) + 1"), None);
    assert_eq!(parse_id_call("identity(r)"), None);
}

#[test]
fn serde_roundtrip() {
    let query = MatchQuery {
        clauses: vec![MatchClause {
            patterns: vec![PatternChain {
                triples: vec![PatternTriple {
                    src: NodeBinding {
                        name: Some("a".into()),
                        label: None,
                    },
                    edge: EdgeBinding {
                        name: None,
                        edge_type: Some("LIKES".into()),
                        direction: EdgeDirection::Both,
                        min_hops: 1,
                        max_hops: 3,
                    },
                    dst: NodeBinding {
                        name: Some("b".into()),
                        label: None,
                    },
                }],
            }],
            optional: true,
        }],
        where_predicates: vec![],
        return_columns: vec![ReturnColumn {
            expr: "a".into(),
            alias: None,
        }],
        distinct: false,
        limit: Some(10),
        offset: None,
        order_by: vec![],
        collection: None,
    };

    let json = sonic_rs::to_string(&query).unwrap();
    let parsed: MatchQuery = sonic_rs::from_str(&json).unwrap();
    assert_eq!(parsed.clauses.len(), 1);
    assert!(parsed.clauses[0].optional);
    assert_eq!(parsed.limit, Some(10));
}
