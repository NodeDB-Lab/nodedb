// SPDX-License-Identifier: BUSL-1.1

use std::collections::{HashMap, HashSet};

use nodedb_query::truth::Edge;
use nodedb_types::Value;

use super::super::ast::ComparisonOp;
use super::super::compiler::parse;
use super::core::triple::tests::{make_csr, make_sparse, props_for};
use super::predicates::{QueryTail, apply_predicate, project_columns};
use super::predicates_eval::{coerce_literal, eval_predicate_truth, identity_op_truth};
use super::properties::PrefetchedDocs;
use super::row::{bind_edge_id, edge_properties_key};
use super::types::BindingRow;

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

#[test]
fn id_predicate_compares_without_numeric_coercion_and_handles_null() {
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

    // 3VL under `!=` and `NOT (id(r) = ...)`: default edge ("") passes, "123"
    // is false, and NULL edge stays Unknown so it is rejected even under NOT.
    for sql in [
        "MATCH (a)-[r:K]->(b) WHERE id(r) != '123' RETURN id(r)",
        "MATCH (a)-[r:K]->(b) WHERE NOT (id(r) = '123') RETURN id(r)",
    ] {
        let q = parse(sql).unwrap();
        let kept = apply_predicate(
            &rows,
            &q.where_predicates[0],
            &csr,
            &store,
            Default::default(),
            &tail,
            None,
        )
        .unwrap();
        let projected = project_columns(&kept, &q.return_columns, &tail).unwrap();
        assert_eq!(projected.len(), 1, "{sql}");
        assert_eq!(projected[0]["id(r)"], Value::String("".into()), "{sql}");
    }

    // `id(r) = NULL` and `NOT (id(r) = NULL)` both evaluate to Unknown.
    for sql in [
        "MATCH (a)-[r:K]->(b) WHERE id(r) = NULL RETURN id(r)",
        "MATCH (a)-[r:K]->(b) WHERE NOT (id(r) = NULL) RETURN id(r)",
        "MATCH (a)-[r:K]->(b) WHERE NOT (id(r) IN ('123', NULL)) RETURN id(r)",
    ] {
        let q = parse(sql).unwrap();
        let kept = apply_predicate(
            &rows,
            &q.where_predicates[0],
            &csr,
            &store,
            Default::default(),
            &tail,
            None,
        )
        .unwrap();
        assert!(kept.is_empty(), "expected 3VL Unknown rejection for {sql}");
    }

    let q_is_null = parse("MATCH (a)-[r:K]->(b) WHERE id(r) IS NULL RETURN id(r)").unwrap();
    let null_kept = apply_predicate(
        &rows,
        &q_is_null.where_predicates[0],
        &csr,
        &store,
        Default::default(),
        &tail,
        None,
    )
    .unwrap();
    assert_eq!(null_kept.len(), 1);
    assert_eq!(null_kept[0]["r"], Value::Null);
}

fn edge_row(w: Option<Value>, x: Option<Value>) -> BindingRow {
    let mut row = BindingRow::new();
    row.insert("a".into(), Value::String("n1".into()));
    row.insert("b".into(), Value::String("n2".into()));
    row.insert("r".into(), Value::String("e1".into()));
    let mut props = HashMap::new();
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
    let edge_vars = HashSet::from(["r".to_string()]);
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

    // Combining edge_id and edge properties under Kleene 3VL.
    let q_combo =
        parse("MATCH (a)-[r:K]->(b) WHERE NOT (id(r) = 'p1' AND r.w = NULL) RETURN b").unwrap();
    let mut r_p1 = edge_row(Some(Value::Integer(5)), None);
    bind_edge_id(&mut r_p1, "r", "p1");
    let mut r_p2 = edge_row(Some(Value::Integer(5)), None);
    bind_edge_id(&mut r_p2, "r", "p2");
    assert!(
        !Edge::Filter.admits(
            eval_predicate_truth(&r_p1, &q_combo.where_predicates[0], &tail, None)
                .unwrap()
                .unwrap()
        )
    );
    assert!(
        Edge::Filter.admits(
            eval_predicate_truth(&r_p2, &q_combo.where_predicates[0], &tail, None)
                .unwrap()
                .unwrap()
        )
    );
}
