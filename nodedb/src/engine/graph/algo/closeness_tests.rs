use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn closeness_path() {
    // a - b - c (path). Middle node b should have highest closeness.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, f64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["centrality"].as_f64().unwrap(),
            )
        })
        .collect();

    assert!(map["b"] > map["a"], "b should have higher closeness than a");
    assert!(map["b"] > map["c"], "b should have higher closeness than c");
}

#[test]
fn closeness_complete_graph() {
    // Fully connected: all nodes equidistant → equal closeness.
    let mut csr = CsrIndex::new(test_scoped_memory());
    for (s, d) in &[
        ("a", "b"),
        ("b", "a"),
        ("b", "c"),
        ("c", "b"),
        ("a", "c"),
        ("c", "a"),
    ] {
        csr.add_edge(s, "L", d).unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let vals: Vec<f64> = rows
        .iter()
        .map(|r| r["centrality"].as_f64().unwrap())
        .collect();

    assert!((vals[0] - vals[1]).abs() < 1e-9);
    assert!((vals[1] - vals[2]).abs() < 1e-9);
    assert!((vals[0] - 1.0).abs() < 1e-9); // CC = 1.0 for complete graph
}

#[test]
fn closeness_disconnected() {
    // a-b connected, c isolated. Wasserman-Faust gives c = 0.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_node("c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, f64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["centrality"].as_f64().unwrap(),
            )
        })
        .collect();

    assert!(map["c"].abs() < 1e-9, "isolated node should have CC=0");
    assert!(map["a"] > 0.0);
}

#[test]
fn closeness_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr).is_empty());
}

#[test]
fn closeness_sort_is_total_nan_goes_last() {
    // Direct comparator test: NaN must sort deterministically after all finite values.
    let mut scores: Vec<(usize, f64)> = vec![(0, f64::NAN), (1, 1.0), (2, 0.5), (3, 0.0)];
    scores.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));
    assert!(!scores[0].1.is_nan());
    assert!(!scores[1].1.is_nan());
    assert!(!scores[2].1.is_nan());
    assert!(scores[3].1.is_nan());
    assert!(scores[0].1 > scores[1].1);
}
