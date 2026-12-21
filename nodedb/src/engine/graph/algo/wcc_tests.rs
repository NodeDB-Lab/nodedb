use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn wcc_single_component() {
    // a -> b -> c -> a (cycle — all connected)
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "a").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    assert_eq!(batch.len(), 3);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let components: Vec<i64> = rows
        .iter()
        .map(|r| r["component_id"].as_i64().unwrap())
        .collect();

    // All same component.
    assert_eq!(components[0], components[1]);
    assert_eq!(components[1], components[2]);
}

#[test]
fn wcc_two_components() {
    // Component 1: a -> b
    // Component 2: c -> d
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    assert_eq!(batch.len(), 4);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, i64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["component_id"].as_i64().unwrap(),
            )
        })
        .collect();

    assert_eq!(map["a"], map["b"]);
    assert_eq!(map["c"], map["d"]);
    assert_ne!(map["a"], map["c"]);
}

#[test]
fn wcc_directed_edges_treated_as_undirected() {
    // a -> b (only outbound). WCC should still put them in same component.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, i64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["component_id"].as_i64().unwrap(),
            )
        })
        .collect();

    assert_eq!(map["a"], map["b"]);
}

#[test]
fn wcc_isolated_nodes() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_node("isolated").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    assert_eq!(batch.len(), 3);

    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let map: std::collections::HashMap<&str, i64> = rows
        .iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap(),
                r["component_id"].as_i64().unwrap(),
            )
        })
        .collect();

    assert_eq!(map["a"], map["b"]);
    assert_ne!(map["a"], map["isolated"]);
}

#[test]
fn wcc_empty_graph() {
    let csr = CsrIndex::new(test_scoped_memory());
    let batch = run(&csr);
    assert!(batch.is_empty());
}

#[test]
fn wcc_chain_graph() {
    // a -> b -> c -> d -> e (single chain = single component)
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.add_edge("d", "L", "e").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(&csr);
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    let components: std::collections::HashSet<i64> = rows
        .iter()
        .map(|r| r["component_id"].as_i64().unwrap())
        .collect();

    assert_eq!(components.len(), 1, "chain should be one component");
}
