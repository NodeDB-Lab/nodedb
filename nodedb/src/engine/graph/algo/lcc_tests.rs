use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn lcc_triangle() {
    // Fully connected triangle: each node has LCC = 1.0.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "a").unwrap();
    csr.add_edge("b", "L", "a").unwrap();
    csr.add_edge("c", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, DEFAULT_HIGH_DEGREE_THRESHOLD, DEFAULT_SAMPLE_PAIRS);
    assert_eq!(batch.len(), 3);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    for row in &rows {
        let coeff = row["coefficient"].as_f64().unwrap();
        assert!(
            (coeff - 1.0).abs() < 1e-9,
            "node {} has LCC {coeff}, expected 1.0",
            row["node_id"]
        );
    }
}

#[test]
fn lcc_star() {
    // Star topology: center a connects to b, c, d. No edges between b, c, d.
    // a has LCC = 0.0 (3 neighbors, 0 edges between them → 0/3).
    // b, c, d have LCC = 0.0 (degree 1 < 2).
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("a", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, DEFAULT_HIGH_DEGREE_THRESHOLD, DEFAULT_SAMPLE_PAIRS);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    for row in &rows {
        let coeff = row["coefficient"].as_f64().unwrap();
        assert!(
            coeff.abs() < 1e-9,
            "node {} has LCC {coeff}, expected 0.0",
            row["node_id"]
        );
    }
}

#[test]
fn lcc_path() {
    // Path: a -> b -> c. Only b has 2 neighbors. No edge a-c → LCC(b) = 0.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, DEFAULT_HIGH_DEGREE_THRESHOLD, DEFAULT_SAMPLE_PAIRS);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, f64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["coefficient"].as_f64().unwrap(),
            )
        })
        .collect();

    assert!(map["a"].abs() < 1e-9); // degree 1
    assert!(map["b"].abs() < 1e-9); // 2 neighbors (a,c) but no a-c edge
    assert!(map["c"].abs() < 1e-9); // degree 1
}

#[test]
fn lcc_empty_graph() {
    let csr = CsrIndex::new(test_scoped_memory());
    let batch = run(&csr, DEFAULT_HIGH_DEGREE_THRESHOLD, DEFAULT_SAMPLE_PAIRS);
    assert!(batch.is_empty());
}

#[test]
fn lcc_single_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_node("lonely").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, DEFAULT_HIGH_DEGREE_THRESHOLD, DEFAULT_SAMPLE_PAIRS);
    assert_eq!(batch.len(), 1);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    assert!(rows[0]["coefficient"].as_f64().unwrap().abs() < 1e-9);
}

#[test]
fn lcc_partial_connectivity() {
    // Diamond: a-b, a-c, b-d, c-d, b-c.
    // Node a: neighbors {b, c}. Edge b-c exists → 1 triangle / 1 pair = 1.0.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("b", "L", "d").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, DEFAULT_HIGH_DEGREE_THRESHOLD, DEFAULT_SAMPLE_PAIRS);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, f64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["coefficient"].as_f64().unwrap(),
            )
        })
        .collect();

    // a has neighbors b,c. b-c edge exists → LCC = 1/1 = 1.0.
    assert!(
        (map["a"] - 1.0).abs() < 1e-9,
        "a LCC = {}, expected 1.0",
        map["a"]
    );
}
