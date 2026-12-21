use super::*;
use crate::engine::graph::test_support::test_scoped_memory;

fn make_csr() -> CsrIndex {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    csr.add_edge("b", "KNOWS", "c").unwrap();
    csr.add_edge("a", "LIKES", "c").unwrap();
    csr
}

#[test]
fn snapshot_captures_all_edges() {
    let mut csr = make_csr();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");

    assert_eq!(snap.node_count(), 3);
    assert_eq!(snap.edge_count(), 3);
}

#[test]
fn snapshot_immutable_while_csr_mutates() {
    let mut csr = make_csr();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");

    // Mutate live CSR after snapshot.
    csr.add_edge("c", "KNOWS", "d").unwrap();

    // Snapshot still has original 3 edges.
    assert_eq!(snap.edge_count(), 3);
    assert_eq!(snap.node_count(), 3);
}

#[test]
fn snapshot_node_lookup() {
    let mut csr = make_csr();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");

    assert_eq!(snap.node_id_raw("a"), Some(0));
    assert_eq!(snap.node_name_raw(0), "a");
    assert_eq!(snap.node_id_raw("nonexistent"), None);
}

#[test]
fn snapshot_edge_iteration() {
    let mut csr = make_csr();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");

    let a_id = snap.node_id_raw("a").unwrap();
    let out_edges: Vec<(u32, u32)> = snap.iter_out_edges_raw(a_id).collect();
    assert_eq!(out_edges.len(), 2); // KNOWS->b, LIKES->c
}

#[test]
fn snapshot_degree() {
    let mut csr = make_csr();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");

    let a_id = snap.node_id_raw("a").unwrap();
    assert_eq!(snap.out_degree_raw(a_id), 2);
    assert_eq!(snap.in_degree_raw(a_id), 0);

    let b_id = snap.node_id_raw("b").unwrap();
    assert_eq!(snap.out_degree_raw(b_id), 1);
    assert_eq!(snap.in_degree_raw(b_id), 1);
}

#[test]
fn snapshot_weighted() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge_weighted("a", "R", "b", 2.5).unwrap();
    csr.add_edge_weighted("b", "R", "c", 7.0).unwrap();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");

    assert!(snap.has_weights());
    let edges: Vec<(u32, u32, f64)> = snap.iter_out_edges_weighted_raw(0).collect();
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].2, 2.5);
}

#[test]
fn snapshot_memory_estimate() {
    let mut csr = make_csr();
    let snap = CsrSnapshot::from_csr(&mut csr).expect("snapshot");
    assert!(snap.estimated_memory_bytes() > 0);
}

#[test]
fn no_compact_snapshot() {
    let mut csr = CsrIndex::new(test_scoped_memory());
    csr.add_edge("a", "L", "b").unwrap();
    // Don't compact — buffer edges only.
    let snap = CsrSnapshot::from_csr_no_compact(&csr);
    // No-compact snapshot captures only dense arrays (empty after no compact).
    assert_eq!(snap.edge_count(), 0);
}
