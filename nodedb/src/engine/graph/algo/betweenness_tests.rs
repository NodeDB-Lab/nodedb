use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn betweenness_path_graph() {
    // a -> b -> c -> d (linear path)
    // b and c are on all shortest paths between endpoints.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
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

    // b and c should have highest betweenness (they bridge a-d).
    assert!(map["b"] > map["a"]);
    assert!(map["c"] > map["d"]);
    // Endpoints have zero betweenness (no shortest paths pass through them).
    assert!(map["a"].abs() < 1e-9);
    assert!(map["d"].abs() < 1e-9);
}

#[test]
fn betweenness_triangle() {
    // Fully connected triangle: all betweenness = 0.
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

    let batch = run(&csr, &AlgoParams::default());
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    for row in &rows {
        let c = row["centrality"].as_f64().unwrap();
        assert!(
            c.abs() < 1e-9,
            "node {} has BC {c}, expected 0",
            row["node_id"]
        );
    }
}

#[test]
fn betweenness_star() {
    // Hub a connects to b, c, d. All shortest paths b-c, b-d, c-d go through a.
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

    assert!(map["a"] > map["b"]);
    assert!(map["b"].abs() < 1e-9);
}

#[test]
fn betweenness_with_sampling() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..20 {
        csr.add_edge(&format!("n{i}"), "L", &format!("n{}", i + 1))
            .unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        sample_size: Some(5),
        ..Default::default()
    };
    let batch = run(&csr, &params);
    assert_eq!(batch.len(), 21);
}

#[test]
fn betweenness_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr, &AlgoParams::default()).is_empty());
}

#[test]
fn betweenness_sort_is_total_nan_goes_last() {
    // Direct comparator test: NaN must sort deterministically after all finite values.
    let mut scores: Vec<(usize, f64)> = vec![(0, f64::NAN), (1, 3.0), (2, 1.0), (3, 0.0)];
    scores.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));
    assert!(!scores[0].1.is_nan());
    assert!(!scores[1].1.is_nan());
    assert!(!scores[2].1.is_nan());
    assert!(scores[3].1.is_nan());
    assert!(scores[0].1 > scores[1].1);
    assert!(scores[1].1 > scores[2].1);
}

#[test]
fn betweenness_sample_zero_falls_back_to_exact_without_non_finite_scale() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let exact = run(&csr, &AlgoParams::default()).to_json().unwrap();
    let sample_zero = run(
        &csr,
        &AlgoParams {
            sample_size: Some(0),
            ..Default::default()
        },
    )
    .to_json()
    .unwrap();
    assert_eq!(sample_zero, exact);
}
