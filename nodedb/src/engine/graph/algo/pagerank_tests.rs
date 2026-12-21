use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

fn triangle_csr() -> CsrIndex {
    // a -> b -> c -> a (cycle)
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "a").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");
    csr
}

#[test]
fn pagerank_uniform_cycle() {
    let csr = triangle_csr();
    let params = AlgoParams::default();
    let batch = run(&csr, &params);

    // Symmetric cycle → all ranks equal ≈ 1/3.
    assert_eq!(batch.len(), 3);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    for row in &rows {
        let rank = row["rank"].as_f64().unwrap();
        assert!((rank - 1.0 / 3.0).abs() < 1e-6, "rank {rank} != 1/3");
    }
}

#[test]
fn pagerank_star_topology() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("a", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        max_iterations: Some(50),
        ..Default::default()
    };
    let batch = run(&csr, &params);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let ranks: std::collections::HashMap<&str, f64> = rows
        .iter()
        .map(|r| (r["node_id"].as_str().unwrap(), r["rank"].as_f64().unwrap()))
        .collect();

    assert!(
        ranks["b"] > ranks["a"],
        "b={} should > a={}",
        ranks["b"],
        ranks["a"]
    );
}

#[test]
fn pagerank_empty_graph() {
    let csr = CsrIndex::new(test_scoped_memory());
    let batch = run(&csr, &AlgoParams::default());
    assert!(batch.is_empty());
}

#[test]
fn pagerank_single_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_node("lonely").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 1);
}

#[test]
fn pagerank_dangling_nodes() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_node("c").unwrap(); // dangling
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 3);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let total: f64 = rows.iter().map(|r| r["rank"].as_f64().unwrap()).sum();
    assert!((total - 1.0).abs() < 1e-6, "total rank {total} != 1.0");
}

#[test]
fn pagerank_converges() {
    let csr = triangle_csr();
    let params = AlgoParams {
        tolerance: Some(1e-10),
        max_iterations: Some(100),
        ..Default::default()
    };
    let batch = run(&csr, &params);
    assert_eq!(batch.len(), 3);
}

#[test]
fn personalized_pagerank_biases_toward_seed() {
    use std::collections::HashMap;

    // Symmetric cycle: standard PageRank gives all three nodes ~1/3.
    // Seeding the teleport on "a" must lift "a" above its peers.
    let csr = triangle_csr();
    let mut seed = HashMap::new();
    seed.insert("a".to_string(), 1.0);
    let params = AlgoParams {
        max_iterations: Some(100),
        tolerance: Some(1e-10),
        personalization_vector: Some(seed),
        ..Default::default()
    };
    let batch = run(&csr, &params);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let ranks: std::collections::HashMap<&str, f64> = rows
        .iter()
        .map(|r| (r["node_id"].as_str().unwrap(), r["rank"].as_f64().unwrap()))
        .collect();

    assert!(
        ranks["a"] > ranks["b"] && ranks["a"] > ranks["c"],
        "seed node a={} should outrank b={} and c={}",
        ranks["a"],
        ranks["b"],
        ranks["c"]
    );
    let total: f64 = ranks.values().sum();
    assert!(
        (total - 1.0).abs() < 1e-6,
        "ranks must sum to 1.0, got {total}"
    );
}

#[test]
fn personalized_pagerank_unknown_seed_falls_back_to_uniform() {
    use std::collections::HashMap;

    // A seed naming only nonexistent nodes must not zero out the result —
    // it falls back to standard uniform PageRank.
    let csr = triangle_csr();
    let mut seed = HashMap::new();
    seed.insert("ghost".to_string(), 1.0);
    let params = AlgoParams {
        personalization_vector: Some(seed),
        ..Default::default()
    };
    let batch = run(&csr, &params);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    for row in &rows {
        let rank = row["rank"].as_f64().unwrap();
        assert!((rank - 1.0 / 3.0).abs() < 1e-6, "rank {rank} != 1/3");
    }
}

#[test]
fn pagerank_to_record_batch() {
    let csr = triangle_csr();
    let batch = run(&csr, &AlgoParams::default());
    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_rows(), 3);
    assert_eq!(rb.num_columns(), 2);
    assert_eq!(rb.schema().field(0).name(), "node_id");
    assert_eq!(rb.schema().field(1).name(), "rank");
}

#[test]
fn pagerank_sort_is_total_nan_goes_last() {
    // Direct comparator test: NaN must sort deterministically after all finite values.
    let mut indexed: Vec<(usize, f64)> = vec![(0, f64::NAN), (1, 0.5), (2, 0.3), (3, 0.2)];
    indexed.sort_by(|a, b| cmp_desc_nan_last(a.1, b.1));
    assert!(!indexed[0].1.is_nan());
    assert!(!indexed[1].1.is_nan());
    assert!(!indexed[2].1.is_nan());
    assert!(indexed[3].1.is_nan());
    assert!(indexed[0].1 > indexed[1].1);
    assert!(indexed[1].1 > indexed[2].1);
}
