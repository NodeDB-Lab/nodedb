use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

fn weighted_graph() -> CsrIndex {
    // a --(2.0)--> b --(3.0)--> c
    // a --(10.0)-> c  (direct but longer)
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge_weighted("a", "R", "b", 2.0).unwrap();
    csr.add_edge_weighted("b", "R", "c", 3.0).unwrap();
    csr.add_edge_weighted("a", "R", "c", 10.0).unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");
    csr
}

fn parse_results(batch: &AlgoResultBatch) -> std::collections::HashMap<String, f64> {
    let json = batch.to_json().unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
    rows.iter()
        .map(|r| {
            (
                r["node_id"].as_str().unwrap().to_string(),
                // f64::INFINITY serializes as null in JSON.
                r["distance"].as_f64().unwrap_or(f64::INFINITY),
            )
        })
        .collect()
}

#[test]
fn sssp_shortest_via_relay() {
    let csr = weighted_graph();
    let params = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params).unwrap();
    let dists = parse_results(&batch);

    assert_eq!(dists["a"], 0.0);
    assert_eq!(dists["b"], 2.0);
    assert_eq!(dists["c"], 5.0); // via b (2+3) < direct (10)
}

#[test]
fn sssp_unreachable_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge_weighted("a", "R", "b", 1.0).unwrap();
    csr.add_node("island").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params).unwrap();
    let dists = parse_results(&batch);

    assert_eq!(dists["a"], 0.0);
    assert_eq!(dists["b"], 1.0);
    assert!(dists["island"].is_infinite());
}

#[test]
fn sssp_unweighted_defaults_to_one() {
    // Unweighted edges default to 1.0.
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    csr.add_edge("c", "L", "d").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params).unwrap();
    let dists = parse_results(&batch);

    assert_eq!(dists["a"], 0.0);
    assert_eq!(dists["b"], 1.0);
    assert_eq!(dists["c"], 2.0);
    assert_eq!(dists["d"], 3.0);
}

#[test]
fn sssp_missing_source() {
    let csr = CsrIndex::new(test_scoped_memory());
    let params = AlgoParams {
        source_node: Some("nonexistent".into()),
        ..Default::default()
    };
    let result = run(&csr, &params);
    // Empty graph returns empty batch (not error) since node_count is 0.
    assert!(result.unwrap().is_empty());
}

#[test]
fn sssp_missing_source_in_nonempty_graph() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        source_node: Some("nonexistent".into()),
        ..Default::default()
    };
    let result = run(&csr, &params);
    assert!(result.is_err());
}

#[test]
fn sssp_no_source_param() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams::default();
    let result = run(&csr, &params);
    assert!(result.is_err());
}

#[test]
fn sssp_single_node() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_node("solo").unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        source_node: Some("solo".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params).unwrap();
    let dists = parse_results(&batch);
    assert_eq!(dists["solo"], 0.0);
}

#[test]
fn sssp_to_record_batch() {
    let csr = weighted_graph();
    let params = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params).unwrap();
    let rb = batch.to_record_batch().unwrap();
    assert_eq!(rb.num_rows(), 3);
    assert_eq!(rb.schema().field(0).name(), "node_id");
    assert_eq!(rb.schema().field(1).name(), "distance");
}

#[test]
fn sssp_diamond_graph() {
    // Diamond: a -> b (1), a -> c (4), b -> d (2), c -> d (1)
    // Shortest a->d: a->b->d = 3 (not a->c->d = 5)
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge_weighted("a", "R", "b", 1.0).unwrap();
    csr.add_edge_weighted("a", "R", "c", 4.0).unwrap();
    csr.add_edge_weighted("b", "R", "d", 2.0).unwrap();
    csr.add_edge_weighted("c", "R", "d", 1.0).unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    let batch = run(&csr, &params).unwrap();
    let dists = parse_results(&batch);

    assert_eq!(dists["a"], 0.0);
    assert_eq!(dists["b"], 1.0);
    assert_eq!(dists["c"], 4.0);
    assert_eq!(dists["d"], 3.0); // via b
}

#[test]
fn sssp_rejects_negative_weights() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge_weighted("a", "R", "b", -1.0).unwrap();
    csr.compact()
        .expect("test governor ceiling covers this reservation");

    let params = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    let result = run(&csr, &params);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("non-negative"), "error: {err}");
}

#[test]
fn ordf64_total_cmp_nan_sorts_after_finite() {
    // NaN must sort deterministically in a BinaryHeap<Reverse<(OrdF64, u32)>>.
    // total_cmp places NaN after +∞ after finite; in a min-heap (Reverse),
    // NaN pops last (highest OrdF64 value = last out of min-heap).
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    let mut heap: BinaryHeap<Reverse<(OrdF64, u32)>> = BinaryHeap::new();
    heap.push(Reverse((OrdF64(f64::NAN), 0)));
    heap.push(Reverse((OrdF64(1.0), 1)));
    heap.push(Reverse((OrdF64(5.0), 2)));
    heap.push(Reverse((OrdF64(0.5), 3)));

    // Min-heap: 0.5 pops first, then 1.0, then 5.0, then NaN.
    let first = heap.pop().unwrap().0.0.0;
    assert_eq!(first, 0.5);
    let second = heap.pop().unwrap().0.0.0;
    assert_eq!(second, 1.0);
    let third = heap.pop().unwrap().0.0.0;
    assert_eq!(third, 5.0);
    let last = heap.pop().unwrap().0.0.0;
    assert!(
        last.is_nan(),
        "NaN should pop last from min-heap, got {last}"
    );
}
