use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn harmonic_path() {
    // a - b - c. b has shortest distances to a (1) and c (1).
    // HC(b) = (1/1 + 1/1) / 2 = 1.0
    // HC(a) = (1/1 + 1/2) / 2 = 0.75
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

    assert!(map["b"] > map["a"]);
    assert!(map["b"] > map["c"]);
}

#[test]
fn harmonic_disconnected() {
    // a-b connected, c isolated. c still gets HC=0 naturally.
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

    assert!(map["c"].abs() < 1e-9);
    assert!(map["a"] > 0.0);
}

#[test]
fn harmonic_complete() {
    // Fully connected 3-node graph: HC = 1.0 for all.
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
    for row in &rows {
        let c = row["centrality"].as_f64().unwrap();
        assert!((c - 1.0).abs() < 1e-9);
    }
}

#[test]
fn harmonic_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr).is_empty());
}

#[test]
fn harmonic_sort_is_total_nan_goes_last() {
    // Direct comparator test: NaN must sort after all finite values.
    let mut scores: Vec<(usize, f64)> = vec![(0, f64::NAN), (1, 0.9), (2, 0.5), (3, 0.1)];
    scores.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));
    // Largest finite first, NaN last.
    assert!(!scores[0].1.is_nan());
    assert!(!scores[1].1.is_nan());
    assert!(!scores[2].1.is_nan());
    assert!(scores[3].1.is_nan());
    // Descending order among finite values.
    assert!(scores[0].1 > scores[1].1);
    assert!(scores[1].1 > scores[2].1);
}
