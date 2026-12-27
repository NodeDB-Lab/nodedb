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

    let batch = run(&csr, &AlgoParams::default());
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
    assert!(run(&csr, &AlgoParams::default()).is_empty());
}

#[test]
fn harmonic_sampled_handles_single_and_multi_pivot_and_exact_fallback() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..8 {
        csr.add_edge(&format!("n{i}"), "L", &format!("n{}", i + 1))
            .unwrap();
    }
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

    let sample_large = run(
        &csr,
        &AlgoParams {
            sample_size: Some(100),
            ..Default::default()
        },
    )
    .to_json()
    .unwrap();
    assert_eq!(sample_large, exact);

    for k in [1usize, 3] {
        let sampled = run(
            &csr,
            &AlgoParams {
                sample_size: Some(k),
                ..Default::default()
            },
        );
        assert_eq!(sampled.len(), 9);
        let rows: Vec<serde_json::Value> =
            serde_json::from_slice(&sampled.to_json().unwrap()).unwrap();
        for row in &rows {
            let c = row["centrality"].as_f64().unwrap();
            assert!(c.is_finite() && c > 0.0 && c <= 1.0, "k={k} row={row}");
        }
    }
}

#[test]
fn harmonic_sampled_pivot_in_small_disconnected_component_keeps_exact_score() {
    let pivots = super::super::util::sample_nodes(8, Some(3)).unwrap();
    let solo_pivot = pivots[0];
    let partner = (0..8).find(|i| !pivots.contains(i)).unwrap();
    let other_nodes: Vec<usize> = (0..8)
        .filter(|&i| i != solo_pivot && i != partner)
        .collect();

    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..8 {
        csr.add_node(&format!("n{i}")).unwrap();
    }
    csr.add_edge(&format!("n{solo_pivot}"), "L", &format!("n{partner}"))
        .unwrap();
    for pair in other_nodes.windows(2) {
        csr.add_edge(&format!("n{}", pair[0]), "L", &format!("n{}", pair[1]))
            .unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let target_name = format!("n{solo_pivot}");
    let exact_rows: Vec<serde_json::Value> =
        serde_json::from_slice(&run(&csr, &AlgoParams::default()).to_json().unwrap()).unwrap();
    let sampled_rows: Vec<serde_json::Value> = serde_json::from_slice(
        &run(
            &csr,
            &AlgoParams {
                sample_size: Some(3),
                ..Default::default()
            },
        )
        .to_json()
        .unwrap(),
    )
    .unwrap();
    let exact_score = exact_rows
        .iter()
        .find(|r| r["node_id"] == target_name)
        .unwrap()["centrality"]
        .as_f64()
        .unwrap();
    let sampled_score = sampled_rows
        .iter()
        .find(|r| r["node_id"] == target_name)
        .unwrap()["centrality"]
        .as_f64()
        .unwrap();
    assert!(exact_score > 0.0);
    assert!(
        (sampled_score - exact_score).abs() < 1e-12,
        "pivot {target_name} expected {exact_score}, got {sampled_score}"
    );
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

/// The score of a node that is no pivot comes from the pivots alone. The path
/// has 9 nodes and the pivots of a sample of 3 are nodes 3, 6 and 7.
#[test]
fn harmonic_sampled_scores_a_node_from_its_distance_to_the_pivots() {
    let mut pivots = super::super::util::sample_nodes(9, Some(3)).unwrap();
    pivots.sort_unstable();
    assert_eq!(pivots, [3, 6, 7]);

    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..8 {
        csr.add_edge(&format!("n{i}"), "L", &format!("n{}", i + 1))
            .unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");
    let params = AlgoParams {
        sample_size: Some(3),
        ..Default::default()
    };
    let rows: Vec<serde_json::Value> =
        serde_json::from_slice(&run(&csr, &params).to_json().unwrap()).unwrap();
    for (node, expected) in [("n0", 3.0 / 14.0), ("n5", 2.0 / 3.0), ("n8", 17.0 / 30.0)] {
        let row = rows.iter().find(|r| r["node_id"] == node).unwrap();
        let got = row["centrality"].as_f64().unwrap();
        assert!(
            (got - expected).abs() < 1e-12,
            "{node}: {got} != {expected}"
        );
    }
}
