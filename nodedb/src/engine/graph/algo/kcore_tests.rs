use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

#[test]
fn kcore_triangle() {
    // Fully connected triangle: each node has degree 2 → all in 2-core.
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
        assert_eq!(row["coreness"].as_i64().unwrap(), 2);
    }
}

#[test]
fn kcore_star() {
    // Hub a connects to b, c, d. a has degree 3, leaves have degree 1.
    // 1-core includes all. 2-core: none (removing leaves drops a to 0).
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("a", "L", "d").unwrap();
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
                r["coreness"].as_i64().unwrap(),
            )
        })
        .collect();

    // All nodes have coreness 1 (1-core is the whole graph, 2-core is empty).
    assert_eq!(map["a"], 1);
    assert_eq!(map["b"], 1);
}

#[test]
fn kcore_with_dense_subgraph() {
    // K4 (a,b,c,d fully connected) + pendant e connected only to a.
    // K4 nodes: coreness 3. e: coreness 1.
    let mut csr = CsrIndex::new(test_scoped_memory());
    let k4 = ["a", "b", "c", "d"];
    for i in 0..4 {
        for j in 0..4 {
            if i != j {
                csr.add_edge(k4[i], "L", k4[j]).unwrap();
            }
        }
    }
    csr.add_edge("a", "L", "e").unwrap();
    csr.add_edge("e", "L", "a").unwrap();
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
                r["coreness"].as_i64().unwrap(),
            )
        })
        .collect();

    assert_eq!(map["a"], 3);
    assert_eq!(map["b"], 3);
    assert_eq!(map["c"], 3);
    assert_eq!(map["d"], 3);
    assert_eq!(map["e"], 1);
}

#[test]
fn kcore_isolated_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_node("isolated").unwrap();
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
                r["coreness"].as_i64().unwrap(),
            )
        })
        .collect();

    assert_eq!(map["isolated"], 0);
    assert_eq!(map["a"], 1);
}

#[test]
fn kcore_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr).is_empty());
}
