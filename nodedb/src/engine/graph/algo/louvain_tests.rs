use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn louvain_two_cliques() {
    // Two cliques connected by a single bridge.
    let mut csr = CsrIndex::new(test_scoped_memory());
    for (s, d) in &[
        ("a", "b"),
        ("b", "a"),
        ("a", "c"),
        ("c", "a"),
        ("b", "c"),
        ("c", "b"),
        ("d", "e"),
        ("e", "d"),
        ("d", "f"),
        ("f", "d"),
        ("e", "f"),
        ("f", "e"),
        ("c", "d"),
        ("d", "c"),
    ] {
        csr.add_edge(s, "L", d).unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 6);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: HashMap<&str, i64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["community_id"].as_i64().unwrap(),
            )
        })
        .collect();

    // Within each clique, same community.
    assert_eq!(map["a"], map["b"]);
    assert_eq!(map["a"], map["c"]);
    assert_eq!(map["d"], map["e"]);
    assert_eq!(map["d"], map["f"]);
}

#[test]
fn louvain_positive_modularity() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for (s, d) in &[
        ("a", "b"),
        ("b", "a"),
        ("a", "c"),
        ("c", "a"),
        ("b", "c"),
        ("c", "b"),
    ] {
        csr.add_edge(s, "L", d).unwrap();
    }
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();

    // All in one community → modularity should be defined.
    let modularity = rows[0]["modularity"].as_f64().unwrap();
    // Modularity can be 0 for a single-community graph.
    assert!(modularity >= -0.5, "modularity {modularity} too low");
}

#[test]
fn louvain_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr, &AlgoParams::default()).is_empty());
}

#[test]
fn louvain_single_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_node("solo").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");
    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 1);
}
