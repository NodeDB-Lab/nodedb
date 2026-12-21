use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn diameter_path() {
    // a - b - c - d (path of length 3).
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(
        &csr,
        &AlgoParams {
            mode: Some("EXACT".into()),
            ..Default::default()
        },
    );
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();

    assert_eq!(rows[0]["diameter"].as_i64().unwrap(), 3);
    assert_eq!(rows[0]["radius"].as_i64().unwrap(), 2);
}

#[test]
fn diameter_triangle() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for (s, d) in &[("a", "b"), ("b", "c"), ("c", "a")] {
        csr.add_edge(s, "L", d).unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(
        &csr,
        &AlgoParams {
            mode: Some("EXACT".into()),
            ..Default::default()
        },
    );
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();

    // Directed triangle: diameter depends on direction. With undirected
    // treatment, max distance is 1 (all directly connected).
    let d = rows[0]["diameter"].as_i64().unwrap();
    assert!((1..=2).contains(&d));
}

#[test]
fn diameter_approximate() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.add_edge("d", "L", "e").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    // Approximate should give a reasonable result.
    let batch = run(&csr, &AlgoParams::default());
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();

    let d = rows[0]["diameter"].as_i64().unwrap();
    // Double-sweep gives exact result for paths.
    assert_eq!(d, 4);
}

#[test]
fn diameter_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr, &AlgoParams::default()).is_empty());
}

#[test]
fn diameter_single_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_node("solo").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(
        &csr,
        &AlgoParams {
            mode: Some("EXACT".into()),
            ..Default::default()
        },
    );
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    assert_eq!(rows[0]["diameter"].as_i64().unwrap(), 0);
}
