// SPDX-License-Identifier: Apache-2.0

use super::types::{CsrIndex, Direction};
use crate::test_support::test_memory;

#[test]
fn simple_graph_pays_zero_parallel_edge_id_overhead() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("alice", "BUYS", "laptop", "orders")
        .unwrap();
    csr.add_edge_in_collection("alice", "BUYS", "mouse", "orders")
        .unwrap();

    assert!(!csr.has_parallel_edge_ids());
    assert!(csr.out_edge_ids.is_none());
    assert!(csr.in_edge_ids.is_none());
    assert!(csr.buffer_out_edge_ids.iter().all(Vec::is_empty));
    assert!(csr.buffer_in_edge_ids.iter().all(Vec::is_empty));

    csr.compact().unwrap();
    assert!(!csr.has_parallel_edge_ids());
    assert!(csr.out_edge_ids.is_none());
    assert!(csr.in_edge_ids.is_none());

    let bytes = csr.checkpoint_to_bytes().unwrap();
    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .unwrap()
        .unwrap();
    assert!(!restored.has_parallel_edge_ids());
    assert!(restored.out_edge_ids.is_none());
    assert!(restored.in_edge_ids.is_none());
    assert_eq!(restored.edge_count(), 2);
}

#[test]
fn parallel_edges_coexist_across_compaction_and_targeted_delete() {
    let mut csr = CsrIndex::new(test_memory());
    // Default "" plus two named parallel edges between same endpoints in one collection.
    csr.add_edge_with_id_in_collection("alice", "BUYS", "laptop", "", "orders")
        .unwrap();
    csr.add_edge_with_id_in_collection("alice", "BUYS", "laptop", "p1", "orders")
        .unwrap();
    csr.add_edge_with_id_in_collection("alice", "BUYS", "laptop", "p2", "orders")
        .unwrap();

    assert!(csr.has_parallel_edge_ids());
    assert_eq!(csr.edge_count(), 3);
    assert_eq!(csr.out_degree_raw(csr.node_id_raw("alice").unwrap()), 3);
    assert_eq!(csr.in_degree_raw(csr.node_id_raw("laptop").unwrap()), 3);

    // Deduplication keys on 5-tuple: re-adding p1 is a no-op, leaving 3 edges.
    csr.add_edge_with_id_in_collection("alice", "BUYS", "laptop", "p1", "orders")
        .unwrap();
    assert_eq!(csr.edge_count(), 3);

    // Compact into dense arrays and verify edge IDs survive checkpoint round-trip.
    csr.compact().unwrap();
    assert!(csr.out_edge_ids.is_some());
    assert!(csr.in_edge_ids.is_some());
    let mut ids: Vec<String> = csr
        .neighbors_in_collection_with_ids("alice", &["BUYS"], Direction::Out, "orders")
        .into_iter()
        .map(|(_, _, eid)| eid)
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["", "p1", "p2"]);

    // Targeted deletion in dense removes ONLY p1; "" and p2 remain.
    csr.remove_edge_with_id_in_collection("alice", "BUYS", "laptop", "p1", "orders");
    assert_eq!(csr.edge_count(), 2);
    let mut after_del: Vec<String> = csr
        .neighbors_in_collection_with_ids("alice", &["BUYS"], Direction::Out, "orders")
        .into_iter()
        .map(|(_, _, eid)| eid)
        .collect();
    after_del.sort();
    assert_eq!(after_del, vec!["", "p2"]);

    let bytes = csr.checkpoint_to_bytes().unwrap();
    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .unwrap()
        .unwrap();
    assert!(restored.has_parallel_edge_ids());
    assert_eq!(restored.edge_count(), 2);
    let mut restored_ids: Vec<String> = restored
        .neighbors_in_collection_with_ids("alice", &["BUYS"], Direction::Out, "orders")
        .into_iter()
        .map(|(_, _, eid)| eid)
        .collect();
    restored_ids.sort();
    assert_eq!(restored_ids, vec!["", "p2"]);

    // Adding a buffered edge and targeted-deleting it removes only that buffered copy.
    csr.add_edge_with_id_in_collection("alice", "BUYS", "laptop", "p3", "orders")
        .unwrap();
    assert_eq!(csr.edge_count(), 3);
    csr.remove_edge_with_id_in_collection("alice", "BUYS", "laptop", "p3", "orders");
    assert_eq!(csr.edge_count(), 2);
}

#[test]
fn weighted_parallel_edges_track_independent_weights_and_delete() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted_with_id_in_collection("a", "SHIP", "b", "fast", "net", 2.5)
        .unwrap();
    csr.add_edge_weighted_with_id_in_collection("a", "SHIP", "b", "slow", "net", 9.0)
        .unwrap();

    for compacted in [false, true] {
        if compacted {
            csr.compact().unwrap();
        }
        let mut weighted: Vec<(String, f64)> = csr
            .neighbor_rows_with_weights("a", &["SHIP"], Direction::Out, Some("net"), true)
            .into_iter()
            .map(|(_, _, eid, w)| (eid, w))
            .collect();
        weighted.sort_by(|x, y| x.0.cmp(&y.0));
        assert_eq!(weighted, vec![("fast".into(), 2.5), ("slow".into(), 9.0)]);
    }

    csr.remove_edge_with_id_in_collection("a", "SHIP", "b", "slow", "net");
    let remaining =
        csr.neighbor_rows_with_weights("a", &["SHIP"], Direction::Out, Some("net"), true);
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].2, "fast");
    assert_eq!(remaining[0].3, 2.5);
}
