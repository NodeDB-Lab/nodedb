// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::test_support::test_memory;

#[test]
fn unweighted_graph_has_no_weight_arrays() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    assert!(!csr.has_weights());
    assert!(csr.out_weights.is_none());
    assert!(csr.in_weights.is_none());
}

#[test]
fn weighted_edge_basic() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted("a", "ROAD", "b", 5.0).unwrap();
    csr.add_edge_weighted("b", "ROAD", "c", 3.0).unwrap();
    csr.add_edge("c", "ROAD", "d").unwrap(); // unweighted → 1.0

    assert!(csr.has_weights());
    assert_eq!(csr.edge_weight("a", "ROAD", "b"), Some(5.0));
    assert_eq!(csr.edge_weight("b", "ROAD", "c"), Some(3.0));
    assert_eq!(csr.edge_weight("c", "ROAD", "d"), Some(1.0));
    assert_eq!(csr.edge_weight("a", "ROAD", "c"), None);
}

#[test]
fn weighted_edges_survive_compaction() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted("a", "R", "b", 2.5).unwrap();
    csr.add_edge_weighted("b", "R", "c", 7.0).unwrap();
    csr.add_edge("c", "R", "d").unwrap();

    csr.compact()
        .expect("test governor ceiling covers this reservation");

    assert!(csr.has_weights());
    assert_eq!(csr.edge_weight("a", "R", "b"), Some(2.5));
    assert_eq!(csr.edge_weight("b", "R", "c"), Some(7.0));
    assert_eq!(csr.edge_weight("c", "R", "d"), Some(1.0));
}

#[test]
fn weighted_edge_remove_keeps_weights_consistent() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted("a", "R", "b", 2.0).unwrap();
    csr.add_edge_weighted("a", "R", "c", 3.0).unwrap();
    csr.add_edge_weighted("a", "R", "d", 4.0).unwrap();

    csr.remove_edge("a", "R", "c");

    assert_eq!(csr.edge_weight("a", "R", "b"), Some(2.0));
    assert_eq!(csr.edge_weight("a", "R", "c"), None);
    assert_eq!(csr.edge_weight("a", "R", "d"), Some(4.0));
}

#[test]
fn iter_out_edges_weighted_returns_weights() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted("a", "R", "b", 2.5).unwrap();
    csr.add_edge_weighted("a", "R", "c", 7.0).unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let edges: Vec<(u32, LocalNodeId, f64)> = csr.iter_out_edges_weighted(csr.local(0)).collect();
    assert_eq!(edges.len(), 2);

    let weights: Vec<f64> = edges.iter().map(|e| e.2).collect();
    assert!(weights.contains(&2.5));
    assert!(weights.contains(&7.0));
}

#[test]
fn mixed_weighted_unweighted_backfill() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    assert!(!csr.has_weights());

    csr.add_edge_weighted("c", "L", "d", 5.0).unwrap();
    assert!(csr.has_weights());
    assert_eq!(csr.edge_weight("a", "L", "b"), Some(1.0));
    assert_eq!(csr.edge_weight("c", "L", "d"), Some(5.0));
}

#[test]
fn extract_weight_from_empty_properties() {
    assert_eq!(extract_weight_from_properties(b""), 1.0);
}

fn stored(fields: Vec<(&str, nodedb_types::Value)>) -> Vec<u8> {
    crate::properties::encode_edge_properties(
        fields
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
    .expect("encode properties")
}

#[test]
fn extract_weight_f64() {
    let buf = stored(vec![("weight", nodedb_types::Value::Float(0.75))]);
    assert_eq!(extract_weight_from_properties(&buf), 0.75);
}

#[test]
fn extract_weight_integer() {
    let buf = stored(vec![("weight", nodedb_types::Value::Integer(42))]);
    assert_eq!(extract_weight_from_properties(&buf), 42.0);
}

#[test]
fn extract_weight_decimal() {
    let buf = stored(vec![(
        "weight",
        nodedb_types::Value::Decimal("12.50".parse().expect("decimal")),
    )]);
    assert_eq!(extract_weight_from_properties(&buf), 12.5);
}

#[test]
fn extract_weight_from_a_plain_map() {
    let buf = nodedb_types::json_msgpack::value_to_msgpack(&nodedb_types::Value::Object(
        [("weight".to_string(), nodedb_types::Value::Float(2.5))].into(),
    ))
    .expect("encode plain");
    assert_eq!(extract_weight_from_properties(&buf), 2.5);
}

#[test]
fn extract_weight_missing_key() {
    let buf = stored(vec![("color", nodedb_types::Value::String("red".into()))]);
    assert_eq!(extract_weight_from_properties(&buf), 1.0);
}

#[test]
fn a_non_numeric_or_malformed_weight_defaults_to_one() {
    let buf = stored(vec![("weight", nodedb_types::Value::String("5".into()))]);
    assert_eq!(extract_weight_from_properties(&buf), 1.0);
    assert_eq!(extract_weight_from_properties(&[0xc1]), 1.0);
}
