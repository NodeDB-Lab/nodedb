use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

fn fully_connected_triangle() -> CsrIndex {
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
    csr
}

#[test]
fn triangle_count_single_triangle() {
    let csr = fully_connected_triangle();

    let batch = run(
        &csr,
        &AlgoParams {
            mode: Some("GLOBAL".into()),
            ..Default::default()
        },
    );
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    assert_eq!(rows[0]["triangles"].as_i64().unwrap(), 1);
}

#[test]
fn triangle_per_node() {
    let csr = fully_connected_triangle();

    let batch = run(&csr, &AlgoParams::default());
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();

    for row in &rows {
        assert_eq!(row["triangles"].as_i64().unwrap(), 1);
    }
}

#[test]
fn triangle_no_triangles() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let batch = run(
        &csr,
        &AlgoParams {
            mode: Some("GLOBAL".into()),
            ..Default::default()
        },
    );
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    assert_eq!(rows[0]["triangles"].as_i64().unwrap(), 0);
}

#[test]
fn triangle_two_triangles() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for (s, d) in &[
        ("a", "b"),
        ("b", "a"),
        ("a", "c"),
        ("c", "a"),
        ("b", "c"),
        ("c", "b"),
        ("b", "d"),
        ("d", "b"),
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
            mode: Some("GLOBAL".into()),
            ..Default::default()
        },
    );
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    assert_eq!(rows[0]["triangles"].as_i64().unwrap(), 2);
}

#[test]
fn triangle_empty() {
    let csr = CsrIndex::new(test_scoped_memory());
    assert!(run(&csr, &AlgoParams::default()).is_empty());
}

#[test]
fn tail_after_basic() {
    let sorted = vec![1, 3, 5, 7, 9];
    assert_eq!(tail_after(&sorted, 3), &[5, 7, 9]);
    assert_eq!(tail_after(&sorted, 0), &[1, 3, 5, 7, 9]);
    assert_eq!(tail_after(&sorted, 9), &[] as &[u32]);
    assert_eq!(tail_after(&sorted, 4), &[5, 7, 9]);
}
