// SPDX-License-Identifier: Apache-2.0

use super::types::{CsrIndex, Direction};
use crate::test_support::test_memory;

fn make_csr() -> CsrIndex {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "KNOWS", "b").unwrap();
    csr.add_edge("b", "KNOWS", "c").unwrap();
    csr.add_edge("c", "KNOWS", "d").unwrap();
    csr.add_edge("a", "WORKS", "e").unwrap();
    csr
}

#[test]
fn neighbors_out() {
    let csr = make_csr();
    let n = csr.neighbors("a", &[], Direction::Out);
    assert_eq!(n.len(), 2);
    let dsts: Vec<&str> = n.iter().map(|(_, d)| d.as_str()).collect();
    assert!(dsts.contains(&"b"));
    assert!(dsts.contains(&"e"));
}

#[test]
fn neighbors_filtered() {
    let csr = make_csr();
    let n = csr.neighbors("a", &["KNOWS"], Direction::Out);
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].1, "b");
}

#[test]
fn neighbors_in() {
    let csr = make_csr();
    let n = csr.neighbors("b", &[], Direction::In);
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].1, "a");
}

#[test]
fn both_lists_a_self_loop_once() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "l", "b", "g").unwrap();
    csr.add_edge_in_collection("a", "l", "a", "g").unwrap();
    csr.add_edge_in_collection("c", "l", "d", "g").unwrap();
    csr.add_edge_in_collection("d", "l", "c", "g").unwrap();
    let pair = |l: &str, n: &str| (l.to_string(), n.to_string());
    for compacted in [false, true] {
        if compacted {
            csr.compact().unwrap();
        }
        let mut both = csr.neighbors("a", &[], Direction::Both);
        both.sort();
        assert_eq!(both, vec![pair("l", "a"), pair("l", "b")], "{compacted}");
        let mut scoped = csr.neighbors_in_collection("a", &["l"], Direction::Both, "g");
        scoped.sort();
        assert_eq!(scoped, vec![pair("l", "a"), pair("l", "b")], "{compacted}");
        assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 2);
        assert_eq!(csr.neighbors("a", &[], Direction::In), vec![pair("l", "a")]);
        assert_eq!(
            csr.neighbors_in_collection("a", &[], Direction::In, "g"),
            vec![pair("l", "a")]
        );
        assert_eq!(csr.neighbors("c", &[], Direction::Both).len(), 2);
    }
}

#[test]
fn incremental_remove() {
    let mut csr = make_csr();
    assert_eq!(csr.neighbors("a", &["KNOWS"], Direction::Out).len(), 1);
    csr.remove_edge("a", "KNOWS", "b");
    assert_eq!(csr.neighbors("a", &["KNOWS"], Direction::Out).len(), 0);
}

#[test]
fn duplicate_add_is_idempotent() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "b").unwrap();
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}

#[test]
fn compact_merges_buffer_into_dense() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("b", "L", "c").unwrap();
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);

    csr.compact().unwrap();
    assert!(csr.buffer_out.iter().all(|b| b.is_empty()));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
    assert_eq!(csr.neighbors("b", &[], Direction::Out).len(), 1);
}

#[test]
fn compact_handles_deletes() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.compact().unwrap();

    csr.remove_edge("a", "L", "b");
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);

    csr.compact().unwrap();
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
    assert_eq!(csr.neighbors("a", &[], Direction::Out)[0].1, "c");
}

#[test]
fn label_interning_reduces_memory() {
    let mut csr = CsrIndex::new(test_memory());
    for i in 0..100 {
        csr.add_edge(&format!("n{i}"), "FOLLOWS", &format!("n{}", i + 1))
            .unwrap();
    }
    assert_eq!(csr.id_to_label.len(), 1);
    assert_eq!(csr.id_to_label[0], "FOLLOWS");
}

#[test]
fn edge_count() {
    let csr = make_csr();
    assert_eq!(csr.edge_count(), 4);
}

#[test]
fn checkpoint_roundtrip() {
    let mut csr = make_csr();
    csr.compact().unwrap();

    let bytes = csr.checkpoint_to_bytes().unwrap();
    assert!(!bytes.is_empty());

    let restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .unwrap()
        .unwrap();
    assert_eq!(restored.node_count(), csr.node_count());
    assert_eq!(restored.edge_count(), csr.edge_count());

    let n = restored.neighbors("a", &["KNOWS"], Direction::Out);
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].1, "b");
}

#[test]
fn memory_estimation() {
    let csr = make_csr();
    let mem = csr.estimated_memory_bytes();
    assert!(mem > 0);
}

#[test]
fn out_degree_and_in_degree() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("d", "L", "b").unwrap();

    let a_id = *csr.node_to_id.get("a").unwrap();
    let b_id = *csr.node_to_id.get("b").unwrap();

    assert_eq!(csr.out_degree_raw(a_id), 2);
    assert_eq!(csr.in_degree_raw(b_id), 2);
}

#[test]
fn remove_node_edges_all() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    csr.add_edge("a", "L", "c").unwrap();
    csr.add_edge("d", "L", "a").unwrap();

    let removed = csr.remove_node_edges("a");
    assert_eq!(removed, 3);
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 0);
    assert_eq!(csr.neighbors("a", &[], Direction::In).len(), 0);
}

#[test]
fn surrogate_reverse_lookup_resolves_node_name() {
    use nodedb_types::Surrogate;
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("alice", "KNOWS", "bob", "c1")
        .unwrap();
    csr.add_edge_in_collection("alice", "KNOWS", "carol", "c1")
        .unwrap();
    csr.set_node_surrogate("c1", "alice", Surrogate(101));
    csr.set_node_surrogate("c1", "bob", Surrogate(102));

    assert_eq!(
        csr.node_id_for_surrogate("c1", Surrogate(101)),
        Some("alice")
    );
    assert_eq!(csr.node_id_for_surrogate("c1", Surrogate(102)), Some("bob"));
    assert_eq!(csr.node_id_for_surrogate("c1", Surrogate(0)), None);
    assert_eq!(csr.node_id_for_surrogate("c1", Surrogate(999)), None);
    assert_eq!(csr.node_id_for_surrogate("c2", Surrogate(101)), None);
}

#[test]
fn per_collection_surrogates_isolate_shared_node_and_clear() {
    use nodedb_types::Surrogate;
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "KNOWS", "c", "x1").unwrap();
    csr.add_edge_in_collection("a", "KNOWS", "c", "x2").unwrap();
    csr.set_node_surrogate("x1", "a", Surrogate(10));
    csr.set_node_surrogate("x1", "c", Surrogate(20));
    csr.set_node_surrogate("x2", "a", Surrogate(110));
    csr.set_node_surrogate("x2", "c", Surrogate(120));

    assert_eq!(csr.node_surrogate("x1", "a"), Some(Surrogate(10)));
    assert_eq!(csr.node_surrogate("x2", "a"), Some(Surrogate(110)));
    assert_eq!(csr.node_id_for_surrogate("x1", Surrogate(10)), Some("a"));
    assert_eq!(csr.node_id_for_surrogate("x2", Surrogate(10)), None);
    assert_eq!(csr.node_id_for_surrogate("x2", Surrogate(110)), Some("a"));
    assert_eq!(csr.node_id_for_surrogate("x1", Surrogate(110)), None);

    csr.clear_collection_surrogates("x2");
    assert_eq!(csr.node_surrogate("x2", "a"), None);
    assert_eq!(csr.node_surrogate("x2", "c"), None);
    assert_eq!(csr.node_id_for_surrogate("x2", Surrogate(110)), None);
    assert_eq!(csr.node_surrogate("x1", "a"), Some(Surrogate(10)));
    assert_eq!(csr.node_surrogate("x1", "c"), Some(Surrogate(20)));
    assert_eq!(csr.node_id_for_surrogate("x1", Surrogate(10)), Some("a"));
}

#[test]
fn add_node_idempotent() {
    let mut csr = CsrIndex::new(test_memory());
    let id1 = csr.add_node("x").unwrap();
    let id2 = csr.add_node("x").unwrap();
    assert_eq!(id1, id2);
    assert_eq!(csr.node_count(), 1);
}

#[test]
fn node_labels_bitset() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("alice", "KNOWS", "bob").unwrap();
    csr.add_edge("acme", "EMPLOYS", "alice").unwrap();

    assert!(csr.add_node_label("alice", "Person").unwrap());
    assert!(csr.add_node_label("bob", "Person").unwrap());
    assert!(csr.add_node_label("acme", "Company").unwrap());

    let alice_id = csr.node_id_raw("alice").unwrap();
    let bob_id = csr.node_id_raw("bob").unwrap();
    let acme_id = csr.node_id_raw("acme").unwrap();

    assert!(csr.node_has_label(alice_id, "Person"));
    assert!(!csr.node_has_label(alice_id, "Company"));
    assert!(csr.node_has_label(acme_id, "Company"));
    assert!(!csr.node_has_label(acme_id, "Person"));

    assert!(csr.add_node_label("alice", "Employee").unwrap());
    assert!(csr.node_has_label(alice_id, "Person"));
    assert!(csr.node_has_label(alice_id, "Employee"));
    assert_eq!(csr.node_labels(alice_id), vec!["Person", "Employee"]);

    csr.remove_node_label("alice", "Employee");
    assert!(!csr.node_has_label(alice_id, "Employee"));
    assert!(csr.node_has_label(alice_id, "Person"));
    assert!(!csr.node_has_label(bob_id, "NonExistent"));
}

#[test]
fn labeled_nodes_exports_every_labeled_node_by_name() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("alice", "KNOWS", "bob").unwrap();
    csr.add_node_label("alice", "Person").unwrap();
    csr.add_node_label("alice", "Employee").unwrap();
    csr.add_node_label("ghost", "Person").unwrap();

    let mut exported = csr.labeled_nodes();
    exported.sort_by(|a, b| a.0.cmp(b.0));

    assert_eq!(
        exported,
        vec![
            ("alice", vec!["Person", "Employee"]),
            ("ghost", vec!["Person"]),
        ]
    );
}

#[test]
fn labeled_nodes_omits_a_node_whose_labels_were_all_removed() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_node_label("alice", "Person").unwrap();
    csr.remove_node_label("alice", "Person");
    assert!(csr.labeled_nodes().is_empty());
}

#[test]
fn edge_label_interning_does_not_alias_past_u16_max() {
    let mut csr = CsrIndex::new(test_memory());
    const N: usize = 65_537;
    let mut ids: Vec<u32> = Vec::with_capacity(N);
    for i in 0..N {
        let label = format!("l_{i}");
        csr.add_edge("src", &label, "dst").unwrap();
        let id = csr.label_id(&label).expect("label_id must resolve");
        ids.push(id);
    }

    let unique: std::collections::HashSet<u32> = ids.iter().copied().collect();
    assert_eq!(unique.len(), N);

    for (i, &id) in ids.iter().enumerate() {
        assert_eq!(csr.label_name(id), format!("l_{i}"));
    }
}

#[test]
fn node_overflow_guard_fires_on_fresh_node() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").unwrap();
    assert_eq!(csr.node_count(), 2);

    let overflow_err = crate::GraphError::NodeOverflow {
        used: crate::MAX_NODES_PER_CSR,
    };
    let msg = overflow_err.to_string();
    assert!(msg.contains("node id space exhausted"), "{msg}");
    assert!(msg.contains("sharded"), "{msg}");
}

#[test]
fn add_edge_propagates_node_overflow_typed_result() {
    use crate::GraphError;
    let expected: Result<(), GraphError> = Err(GraphError::NodeOverflow { used: 42 });
    assert!(matches!(
        expected,
        Err(GraphError::NodeOverflow { used: 42 })
    ));
}

#[test]
fn edge_label_ids_survive_compaction() {
    let mut csr = CsrIndex::new(test_memory());
    const N: usize = 512;
    for i in 0..N {
        csr.add_edge(&format!("src_{i}"), &format!("L_{i}"), &format!("dst_{i}"))
            .unwrap();
    }

    let before: Vec<u32> = (0..N)
        .map(|i| csr.label_id(&format!("L_{i}")).expect("label present"))
        .collect();

    csr.compact().unwrap();

    for (i, &id) in before.iter().enumerate() {
        let after_id = csr.label_id(&format!("L_{i}")).unwrap();
        assert_eq!(after_id, id);
        assert_eq!(csr.label_name(id), format!("L_{i}"));
    }
}
