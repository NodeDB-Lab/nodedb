use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn degree_star_topology() {
    // Hub a connects to b, c, d.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("a", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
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

    // a has out-degree 3 + in-degree 0 = 3 total. n-1 = 3. DC = 1.0.
    assert!((map["a"] - 1.0).abs() < 1e-9);
    // b has out-degree 0 + in-degree 1 = 1. DC = 1/3.
    assert!((map["b"] - 1.0 / 3.0).abs() < 1e-9);
}

#[test]
fn degree_out_direction() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        direction: Some("OUT".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params);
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

    assert!((map["a"] - 1.0).abs() < 1e-9); // out-degree 2, n-1=2
    assert!(map["b"].abs() < 1e-9); // out-degree 0
}

#[test]
fn degree_empty_graph() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr, &AlgoParams::default()).is_empty());
}

#[test]
fn degree_single_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_node("solo").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");
    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 1);
}

#[test]
fn degree_sort_is_total_nan_goes_last() {
    // Direct comparator test: NaN must sort deterministically after all finite values.
    let mut scores: Vec<(usize, f64)> = vec![(0, f64::NAN), (1, 1.0), (2, 0.333), (3, 0.0)];
    scores.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));
    assert!(!scores[0].1.is_nan());
    assert!(!scores[1].1.is_nan());
    assert!(!scores[2].1.is_nan());
    assert!(scores[3].1.is_nan());
    assert!(scores[0].1 > scores[1].1);
}
