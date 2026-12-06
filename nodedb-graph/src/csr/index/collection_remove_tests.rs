// SPDX-License-Identifier: Apache-2.0

use nodedb_types::Surrogate;

use super::types::{CsrIndex, Direction};
use crate::test_support::test_memory;

#[test]
fn remove_collection_clears_buffered_and_compacted_edges_and_surrogates() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "k", "b", "c0").unwrap();
    csr.add_edge_in_collection("a", "k", "b", "g").unwrap();
    csr.add_edge_weighted_with_id_in_collection("a", "k", "a", "loop-g", "g", 2.5)
        .unwrap();
    csr.add_edge_weighted_with_id_in_collection("a", "k", "b", "e1", "c2", 4.5)
        .unwrap();
    csr.set_node_surrogate("c0", "a", Surrogate::new(10));
    csr.set_node_surrogate("g", "a", Surrogate::new(20));
    csr.set_node_surrogate("g", "b", Surrogate::new(21));
    csr.set_node_surrogate("c2", "a", Surrogate::new(30));
    csr.set_node_surrogate("c2", "b", Surrogate::new(31));

    // Verify buffered removal first, then compact and add more buffered edges.
    csr.compact().unwrap();
    csr.add_edge_weighted_with_id_in_collection("x", "k", "y", "buf-g", "g", 3.0)
        .unwrap();
    csr.add_edge_weighted_with_id_in_collection("x", "k", "y", "buf-c2", "c2", 9.0)
        .unwrap();

    // Tombstone an edge in c2 before dropping g so deleted_edges remapping is covered too.
    csr.add_edge_in_collection("m", "k", "n", "c2").unwrap();
    csr.compact().unwrap();
    csr.remove_edge_in_collection("m", "k", "n", "c2");
    csr.add_edge_in_collection("b1", "k", "b2", "g").unwrap();
    csr.add_edge_weighted_with_id_in_collection("b1", "k", "b2", "keep-c2", "c2", 7.0)
        .unwrap();

    csr.remove_collection("g");

    assert_eq!(csr.collection_id("g"), None);
    assert!(
        csr.neighbors_in_collection_with_ids("a", &[], Direction::Both, "g")
            .is_empty()
    );
    assert!(
        csr.neighbors_in_collection_with_ids("b", &[], Direction::Both, "g")
            .is_empty()
    );
    assert!(
        csr.neighbors_in_collection_with_ids("b1", &[], Direction::Out, "g")
            .is_empty()
    );
    assert_eq!(csr.node_surrogate("g", "a"), None);
    assert_eq!(csr.node_id_for_surrogate("g", Surrogate::new(20)), None);

    // Other collections (`c0` below and `c2` above `g`) must stay completely intact.
    assert_eq!(
        csr.neighbors_in_collection("a", &[], Direction::Out, "c0"),
        vec![("k".to_string(), "b".to_string())]
    );
    assert_eq!(csr.node_surrogate("c0", "a"), Some(Surrogate::new(10)));
    assert_eq!(
        csr.neighbors_in_collection_with_ids("a", &[], Direction::Out, "c2"),
        vec![("k".to_string(), "b".to_string(), "e1".to_string())]
    );
    assert_eq!(
        csr.edge_weight_in_collection_with_id("a", "k", "b", "e1", "c2"),
        Some(4.5)
    );
    assert_eq!(
        csr.neighbors_in_collection_with_ids("x", &[], Direction::Out, "c2"),
        vec![("k".to_string(), "y".to_string(), "buf-c2".to_string())]
    );
    assert_eq!(
        csr.edge_weight_in_collection_with_id("x", "k", "y", "buf-c2", "c2"),
        Some(9.0)
    );
    assert_eq!(
        csr.neighbors_in_collection_with_ids("b1", &[], Direction::Out, "c2"),
        vec![("k".to_string(), "b2".to_string(), "keep-c2".to_string())]
    );
    assert!(
        csr.neighbors_in_collection("m", &[], Direction::Out, "c2")
            .is_empty(),
        "tombstone in remapped collection c2 must stay active"
    );
    assert_eq!(csr.node_surrogate("c2", "a"), Some(Surrogate::new(30)));
    assert_eq!(
        csr.node_id_for_surrogate("c2", Surrogate::new(30)),
        Some("a")
    );

    // Checkpoint roundtrip after removal must not resurrect `g` or corrupt collection IDs.
    let bytes = csr.checkpoint_to_bytes().unwrap();
    let mut restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .unwrap()
        .unwrap();
    assert_eq!(restored.collection_id("g"), None);
    assert_eq!(
        restored.neighbors_in_collection_with_ids("a", &[], Direction::Out, "c2"),
        vec![("k".to_string(), "b".to_string(), "e1".to_string())]
    );
    assert_eq!(
        restored.edge_weight_in_collection_with_id("x", "k", "y", "buf-c2", "c2"),
        Some(9.0)
    );
    assert_eq!(
        restored.node_id_for_surrogate("c2", Surrogate::new(30)),
        Some("a")
    );

    // Recreating and re-inserting into `g` after removal starts fresh without stale edges.
    restored
        .put_edge_with_id_in_collection("p", "k", "q", "new-e", "g", 6.0)
        .unwrap();
    assert_eq!(
        restored.neighbors_in_collection_with_ids("a", &[], Direction::Out, "g"),
        Vec::<(String, String, String)>::new()
    );
    assert_eq!(
        restored.neighbors_in_collection_with_ids("p", &[], Direction::Out, "g"),
        vec![("k".to_string(), "q".to_string(), "new-e".to_string())]
    );
}

#[test]
fn remove_unscoped_zero_collection_preserves_later_collections_through_checkpoint() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("u1", "l", "u2").unwrap();
    csr.add_edge_in_collection("a", "l", "b", "other").unwrap();
    csr.compact().unwrap();

    csr.remove_collection("");
    assert_eq!(csr.collection_id(""), None);
    assert_eq!(
        csr.neighbors_in_collection("u1", &[], Direction::Out, ""),
        Vec::<(String, String)>::new()
    );
    assert_eq!(
        csr.neighbors_in_collection("a", &[], Direction::Out, "other"),
        vec![("l".to_string(), "b".to_string())]
    );

    let bytes = csr.checkpoint_to_bytes().unwrap();
    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .unwrap()
        .unwrap();
    assert_eq!(restored.collection_id(""), None);
    assert_eq!(
        restored.neighbors_in_collection("a", &[], Direction::Out, "other"),
        vec![("l".to_string(), "b".to_string())]
    );
}

#[test]
fn concurrent_rebuild_replays_remove_collection() {
    const JOURNAL_BYTES: usize = 1 << 20;

    let mut live = CsrIndex::new(test_memory());
    live.add_edge_in_collection("a", "k", "b", "g").unwrap();
    live.add_edge_in_collection("a", "k", "c", "other").unwrap();
    live.set_node_surrogate("g", "a", Surrogate::new(11));
    live.set_node_surrogate("other", "a", Surrogate::new(22));
    live.compact().unwrap();

    let seed = live.begin_rebuild(JOURNAL_BYTES).unwrap();

    live.remove_collection("g");
    live.add_edge_in_collection("x", "k", "y", "other").unwrap();
    live.add_edge_in_collection("n1", "k", "n2", "g").unwrap();

    let rebuilt = seed.build(test_memory()).unwrap();
    let copy = live.finish_rebuild(rebuilt, test_memory()).unwrap();

    assert!(
        copy.neighbors_in_collection("a", &[], Direction::Out, "g")
            .is_empty()
    );
    assert_eq!(
        copy.neighbors_in_collection("n1", &[], Direction::Out, "g"),
        vec![("k".to_string(), "n2".to_string())]
    );
    assert_eq!(copy.node_surrogate("g", "a"), None);
    assert_eq!(
        copy.neighbors_in_collection("a", &[], Direction::Out, "other"),
        vec![("k".to_string(), "c".to_string())]
    );
    assert_eq!(
        copy.neighbors_in_collection("x", &[], Direction::Out, "other"),
        vec![("k".to_string(), "y".to_string())]
    );
    assert_eq!(copy.node_surrogate("other", "a"), Some(Surrogate::new(22)));
}
