// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::Value;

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
fn id_call_edge_vars_collects_nested_predicates() {
    let query = MatchQuery {
        clauses: vec![MatchClause {
            patterns: vec![PatternChain {
                triples: vec![PatternTriple {
                    src: NodeBinding {
                        name: Some("a".into()),
                        label: None,
                    },
                    edge: EdgeBinding {
                        name: Some("r".into()),
                        edge_type: Some("K".into()),
                        direction: EdgeDirection::Right,
                        min_hops: 1,
                        max_hops: 1,
                    },
                    dst: NodeBinding {
                        name: Some("b".into()),
                        label: None,
                    },
                }],
            }],
            optional: false,
        }],
        where_predicates: vec![WherePredicate::Not(Box::new(WherePredicate::Or(vec![
            WherePredicate::Id {
                binding: "r".into(),
                op: ComparisonOp::Eq,
                value: "p1".into(),
                rhs_is_id: false,
            },
            WherePredicate::IdIsNull {
                binding: "r".into(),
                negated: true,
            },
        ])))],
        return_columns: vec![],
        distinct: false,
        limit: None,
        offset: None,
        order_by: vec![],
        collection: None,
    };
    assert!(query.id_call_edge_vars().contains("r"));
    assert!(!query.reads_node_properties());
}

#[test]
fn serde_and_msgpack_roundtrip_with_compound_where_predicates() {
    let query = MatchQuery {
        clauses: vec![MatchClause {
            patterns: vec![PatternChain {
                triples: vec![PatternTriple {
                    src: NodeBinding {
                        name: Some("a".into()),
                        label: None,
                    },
                    edge: EdgeBinding {
                        name: Some("r".into()),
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
        where_predicates: vec![WherePredicate::Not(Box::new(WherePredicate::Or(vec![
            WherePredicate::And(vec![
                WherePredicate::NullComparison {
                    binding: "r".into(),
                    field: "w".into(),
                    op: ComparisonOp::Eq,
                },
                WherePredicate::Equals {
                    binding: "r".into(),
                    field: "x".into(),
                    value: "1".into(),
                },
            ]),
            WherePredicate::InList {
                binding: "a".into(),
                field: "k".into(),
                values: vec![Value::Integer(1), Value::Null],
                negated: false,
            },
            WherePredicate::Id {
                binding: "r".into(),
                op: ComparisonOp::Eq,
                value: "e1".into(),
                rhs_is_id: false,
            },
        ])))],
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
    assert!(parsed.reads_node_properties());
    assert!(parsed.edge_property_vars().contains("r"));
    assert!(parsed.id_call_edge_vars().contains("r"));

    let msgpack = zerompk::to_msgpack_vec(&query).unwrap();
    let decoded: MatchQuery = zerompk::from_msgpack(&msgpack).unwrap();
    assert_eq!(decoded.where_predicates.len(), 1);
    assert!(decoded.reads_node_properties());
    assert!(decoded.id_call_edge_vars().contains("r"));
}
