use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn label_prop_triangle() {
    // Fully connected triangle — all should be same community.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "a").unwrap();
    csr.add_edge("b", "L", "a").unwrap();
    csr.add_edge("c", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 3);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let communities: Vec<i64> = rows
        .iter()
        .map(|r| r["community_id"].as_i64().unwrap())
        .collect();

    assert_eq!(communities[0], communities[1]);
    assert_eq!(communities[1], communities[2]);
}

#[test]
fn label_prop_two_communities() {
    // Two cliques connected by a single bridge.
    // Clique 1: a-b-c (fully connected)
    // Clique 2: d-e-f (fully connected)
    // Bridge: c-d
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

    let batch = run(
        &csr,
        &AlgoParams {
            max_iterations: Some(20),
            ..Default::default()
        },
    );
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

    // Within each clique, all should have the same label.
    assert_eq!(map["a"], map["b"]);
    assert_eq!(map["a"], map["c"]);
    assert_eq!(map["d"], map["e"]);
    assert_eq!(map["d"], map["f"]);
}

#[test]
fn label_prop_isolated_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_node("isolated").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr, &AlgoParams::default());
    assert_eq!(batch.len(), 3);
}

#[test]
fn label_prop_empty_graph() {
    let csr = CsrIndex::new(test_scoped_memory());
    let batch = run(&csr, &AlgoParams::default());
    assert!(batch.is_empty());
}

#[test]
fn label_prop_deterministic() {
    // Same graph, same params → same result.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "a").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams::default();
    let r1 = run(&csr, &params).to_json().unwrap();
    let r2 = run(&csr, &params).to_json().unwrap();
    assert_eq!(r1, r2);
}

#[test]
fn shuffle_deterministic_produces_permutation() {
    let mut order: Vec<usize> = (0..10).collect();
    shuffle_deterministic(&mut order, 12345);

    // Should still contain all elements.
    let mut sorted = order.clone();
    sorted.sort();
    assert_eq!(sorted, (0..10).collect::<Vec<_>>());

    // Should be different from identity (overwhelmingly likely for n=10).
    assert_ne!(order, (0..10).collect::<Vec<_>>());
}
