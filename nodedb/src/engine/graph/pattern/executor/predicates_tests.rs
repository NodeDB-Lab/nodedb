// SPDX-License-Identifier: BUSL-1.1

use std::collections::{HashMap, HashSet};

use nodedb_types::Value;

use super::super::ast::ComparisonOp;
use super::predicates::apply_op;
use super::row::bind_edge_id;
use super::types::BindingRow;

#[test]
fn neq_filters_equal_values() {
    assert!(!apply_op(&ComparisonOp::Neq, "alice", "alice"));
    assert!(apply_op(&ComparisonOp::Neq, "alice", "bob"));
}

#[test]
fn eq_keeps_only_matching_values() {
    assert!(apply_op(&ComparisonOp::Eq, "alice", "alice"));
    assert!(!apply_op(&ComparisonOp::Eq, "alice", "bob"));
}

#[test]
fn self_comparison_neq_is_always_false() {
    assert!(!apply_op(&ComparisonOp::Neq, "x", "x"));
    assert!(!apply_op(&ComparisonOp::Neq, "carol", "carol"));
}

#[test]
fn ordering_ops_on_node_identities_preserve_row() {
    for op in &[
        ComparisonOp::Lt,
        ComparisonOp::Lte,
        ComparisonOp::Gt,
        ComparisonOp::Gte,
    ] {
        assert!(apply_op(op, "alice", "bob"), "{op:?} should preserve row");
        assert!(apply_op(op, "alice", "alice"), "{op:?} should preserve row");
    }
}

#[test]
fn rhs_resolved_as_binding_when_present_in_row() {
    let rows: Vec<HashMap<String, String>> = vec![
        [("p1", "alice"), ("p2", "alice")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        [("p1", "alice"), ("p2", "bob")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        [("p1", "carol"), ("p2", "carol")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    ];

    let binding = "p1";
    let value = "p2";
    let op = ComparisonOp::Neq;

    let result: Vec<_> = rows
        .iter()
        .filter(|row| {
            let lhs = match row.get(binding) {
                Some(v) => v.as_str(),
                None => return true,
            };
            let rhs: &str = match row.get(value) {
                Some(v) => v.as_str(),
                None => value,
            };
            apply_op(&op, lhs, rhs)
        })
        .collect();

    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["p1"], "alice");
    assert_eq!(result[0]["p2"], "bob");
}

#[test]
fn rhs_used_as_literal_when_not_a_binding_in_row() {
    let rows: Vec<HashMap<String, String>> = vec![
        [("p1", "alice")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        [("p1", "bob")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    ];

    let binding = "p1";
    let value = "alice";
    let op = ComparisonOp::Neq;

    let result: Vec<_> = rows
        .iter()
        .filter(|row| {
            let lhs = match row.get(binding) {
                Some(v) => v.as_str(),
                None => return true,
            };
            let rhs: &str = match row.get(value) {
                Some(v) => v.as_str(),
                None => value,
            };
            apply_op(&op, lhs, rhs)
        })
        .collect();

    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["p1"], "bob");
}

#[test]
fn id_predicate_compares_without_numeric_coercion_and_handles_null() {
    use super::super::compiler::parse;
    use super::core::triple::tests::{make_csr, make_sparse, props_for};
    use super::predicates::{QueryTail, apply_predicate, project_columns};

    let (csr, store, _dir) = make_csr(&[("a", "K", "b")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let edge_vars = HashSet::from(["r".to_string()]);
    let tail = QueryTail {
        edge_vars: &edge_vars,
        docs: &props,
    };

    let mut r_num = BindingRow::from([
        ("a".into(), Value::String("alice".into())),
        ("r".into(), Value::String("alice|K|bob".into())),
        ("b".into(), Value::String("bob".into())),
    ]);
    bind_edge_id(&mut r_num, "r", "123");

    let r_default = BindingRow::from([
        ("a".into(), Value::String("alice".into())),
        ("r".into(), Value::String("alice|K|bob".into())),
        ("b".into(), Value::String("bob".into())),
    ]);

    let r_null = BindingRow::from([
        ("a".into(), Value::String("alice".into())),
        ("r".into(), Value::Null),
        ("b".into(), Value::Null),
    ]);

    let rows = vec![r_num, r_default, r_null];
    let q_eq = parse("MATCH (a)-[r:K]->(b) WHERE id(r) = '123' RETURN id(r) AS eid").unwrap();
    let filtered = apply_predicate(
        &rows,
        &q_eq.where_predicates[0],
        &csr,
        &store,
        Default::default(),
        &tail,
        None,
    )
    .unwrap();
    assert_eq!(filtered.len(), 1);
    let projected = project_columns(&filtered, &q_eq.return_columns, &tail).unwrap();
    assert_eq!(projected[0]["eid"], Value::String("123".into()));

    let q_empty = parse("MATCH (a)-[r:K]->(b) WHERE id(r) = '' RETURN id(r)").unwrap();
    let empty_filtered = apply_predicate(
        &rows,
        &q_empty.where_predicates[0],
        &csr,
        &store,
        Default::default(),
        &tail,
        None,
    )
    .unwrap();
    assert_eq!(empty_filtered.len(), 1);
    let projected_all = project_columns(&rows, &q_empty.return_columns, &tail).unwrap();
    assert_eq!(projected_all[1]["id(r)"], Value::String("".into()));
    assert_eq!(projected_all[2]["id(r)"], Value::Null);
}
