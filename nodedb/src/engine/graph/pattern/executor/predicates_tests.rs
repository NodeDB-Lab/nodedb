// SPDX-License-Identifier: BUSL-1.1

use nodedb_query::truth::Edge;

use super::super::super::ast::ComparisonOp;
use super::super::super::compiler::parse;
use super::super::predicates_eval::{coerce_literal, eval_predicate_truth, identity_op_truth};
use super::super::properties::{PrefetchedDocs, QueryTail};
use super::super::row::edge_properties_key;
use super::super::types::BindingRow;
use nodedb_types::Value;

#[test]
fn neq_filters_equal_values() {
    assert!(!Edge::Filter.admits(identity_op_truth(&ComparisonOp::Neq, "alice", "alice")));
    assert!(Edge::Filter.admits(identity_op_truth(&ComparisonOp::Neq, "alice", "bob")));
}

#[test]
fn eq_keeps_only_matching_values() {
    assert!(Edge::Filter.admits(identity_op_truth(&ComparisonOp::Eq, "alice", "alice")));
    assert!(!Edge::Filter.admits(identity_op_truth(&ComparisonOp::Eq, "alice", "bob")));
}

#[test]
fn self_comparison_neq_is_always_false() {
    assert!(!Edge::Filter.admits(identity_op_truth(&ComparisonOp::Neq, "x", "x")));
    assert!(!Edge::Filter.admits(identity_op_truth(&ComparisonOp::Neq, "carol", "carol")));
}

#[test]
fn ordering_ops_on_node_identities_preserve_row() {
    for op in [
        ComparisonOp::Lt,
        ComparisonOp::Lte,
        ComparisonOp::Gt,
        ComparisonOp::Gte,
    ] {
        assert!(
            Edge::Filter.admits(identity_op_truth(&op, "alice", "bob")),
            "{op:?} should preserve row"
        );
        assert!(
            Edge::Filter.admits(identity_op_truth(&op, "alice", "alice")),
            "{op:?} should preserve row"
        );
    }
}

#[test]
fn rhs_resolved_as_binding_when_present_in_row() {
    use std::collections::HashMap;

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
            Edge::Filter.admits(identity_op_truth(&op, lhs, rhs))
        })
        .collect();

    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["p1"], "alice");
    assert_eq!(result[0]["p2"], "bob");
}

#[test]
fn rhs_used_as_literal_when_not_a_binding_in_row() {
    use std::collections::HashMap;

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
            Edge::Filter.admits(identity_op_truth(&op, lhs, rhs))
        })
        .collect();

    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["p1"], "bob");
}

fn edge_row(w: Option<Value>, x: Option<Value>) -> BindingRow {
    let mut row = BindingRow::new();
    row.insert("a".into(), Value::String("n1".into()));
    row.insert("b".into(), Value::String("n2".into()));
    row.insert("r".into(), Value::String("e1".into()));
    let mut props = std::collections::HashMap::new();
    if let Some(wv) = w {
        props.insert("w".into(), wv);
    }
    if let Some(xv) = x {
        props.insert("x".into(), xv);
    }
    row.insert(edge_properties_key("r"), Value::Object(props));
    row
}

#[test]
fn edge_where_obeys_kleene_3vl_for_not_and_in() {
    let edge_vars = std::collections::HashSet::from(["r".to_string()]);
    let docs = PrefetchedDocs::new(Some("g".into()));
    let tail = QueryTail {
        edge_vars: &edge_vars,
        docs: &docs,
    };

    // NOT (r.w = NULL AND r.x = 1):
    // - w=5, x=1  => NOT (Unknown AND True)  = NOT(Unknown) = Unknown (false)
    // - w=5, x=2  => NOT (Unknown AND False) = NOT(False)   = True    (true)
    // - w=Null,x=2=> NOT (Unknown AND False) = NOT(False)   = True    (true)
    let q_and = parse("MATCH (a)-[r:K]->(b) WHERE NOT (r.w = NULL AND r.x = 1) RETURN b").unwrap();
    let pred_and = &q_and.where_predicates[0];
    assert!(
        !Edge::Filter.admits(
            eval_predicate_truth(
                &edge_row(Some(Value::Integer(5)), Some(Value::Integer(1))),
                pred_and,
                &tail,
                None
            )
            .unwrap()
            .unwrap()
        )
    );
    assert!(
        Edge::Filter.admits(
            eval_predicate_truth(
                &edge_row(Some(Value::Integer(5)), Some(Value::Integer(2))),
                pred_and,
                &tail,
                None
            )
            .unwrap()
            .unwrap()
        )
    );
    assert!(
        Edge::Filter.admits(
            eval_predicate_truth(
                &edge_row(Some(Value::Null), Some(Value::Integer(2))),
                pred_and,
                &tail,
                None
            )
            .unwrap()
            .unwrap()
        )
    );

    // NOT (r.w IN (1, NULL)):
    // - w=1    => NOT(True)    = False   (false)
    // - w=5    => NOT(Unknown) = Unknown (false)
    // - w=Null => NOT(Unknown) = Unknown (false)
    let q_in = parse("MATCH (a)-[r:K]->(b) WHERE NOT (r.w IN (1, NULL)) RETURN b").unwrap();
    let pred_in = &q_in.where_predicates[0];
    for candidate in [
        Some(Value::Integer(1)),
        Some(Value::Integer(5)),
        Some(Value::Null),
        None,
    ] {
        assert!(
            !Edge::Filter.admits(
                eval_predicate_truth(&edge_row(candidate.clone(), None), pred_in, &tail, None)
                    .unwrap()
                    .unwrap()
            ),
            "expected NOT (r.w IN (1, NULL)) to reject w={candidate:?}"
        );
    }

    // Quoted 'NULL' matches literal string "NULL", unlike unquoted NULL.
    let q_quoted = parse("MATCH (a)-[r:K]->(b) WHERE r.w = 'NULL' RETURN b").unwrap();
    assert!(
        Edge::Filter.admits(
            eval_predicate_truth(
                &edge_row(Some(Value::String("NULL".into())), None),
                &q_quoted.where_predicates[0],
                &tail,
                None
            )
            .unwrap()
            .unwrap()
        )
    );
    assert!(
        !Edge::Filter.admits(
            eval_predicate_truth(
                &edge_row(Some(Value::Null), None),
                &q_quoted.where_predicates[0],
                &tail,
                None
            )
            .unwrap()
            .unwrap()
        )
    );
    assert_eq!(coerce_literal("25"), Value::Integer(25));
}
