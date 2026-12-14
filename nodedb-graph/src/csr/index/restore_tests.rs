// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `csr::index::restore` and parallel-edge checkpoint/delete.

use super::types::{CsrIndex, Direction};
use crate::GraphError;
use crate::test_support::test_memory;

#[test]
fn put_edge_replaces_the_weight_of_a_live_edge_and_reports_the_old_one() {
    let mut csr = CsrIndex::new(test_memory());
    assert_eq!(
        csr.put_edge_in_collection("a", "L", "b", "c", 2.5)
            .expect("first put"),
        None
    );
    assert_eq!(
        csr.put_edge_in_collection("a", "L", "b", "c", 9.0)
            .expect("second put"),
        Some(2.5)
    );
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(9.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}

#[test]
fn put_edge_replaces_the_weight_of_a_compacted_edge() {
    let mut csr = CsrIndex::new(test_memory());
    csr.put_edge_in_collection("a", "L", "b", "c", 2.5)
        .expect("put");
    csr.compact().expect("compact");
    assert_eq!(
        csr.put_edge_in_collection("a", "L", "b", "c", 9.0)
            .expect("reweigh"),
        Some(2.5)
    );
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(9.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
    csr.compact().expect("compact again");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(9.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}

#[test]
fn restoring_an_edge_brings_back_a_deleted_compacted_edge() {
    let mut csr = CsrIndex::new(test_memory());
    csr.put_edge_in_collection("a", "L", "b", "c", 1.0)
        .expect("put");
    csr.compact().expect("compact");
    csr.remove_edge_in_collection("a", "L", "b", "c");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), None);

    csr.restore_edge_in_collection("a", "L", "b", "c", Some(1.0))
        .expect("restore");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(1.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}

#[test]
fn re_adding_a_deleted_compacted_edge_brings_it_back() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "L", "b", "c")
        .expect("edge");
    csr.compact().expect("compact");
    csr.remove_edge_in_collection("a", "L", "b", "c");
    csr.add_edge_in_collection("a", "L", "b", "c")
        .expect("re-add");
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}

#[test]
fn withdrawing_the_newest_isolated_node_removes_it() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").expect("edge");
    csr.put_edge_in_collection("b", "L", "z", "c", 1.0)
        .expect("edge to z");
    csr.remove_edge_in_collection("b", "L", "z", "c");
    csr.set_node_surrogate("c", "z", nodedb_types::Surrogate::new(42));

    csr.withdraw_newest_node("z").expect("withdraw");

    assert!(!csr.contains_node("z"));
    assert_eq!(csr.node_count(), 2);
    assert_eq!(
        csr.node_id_for_surrogate("c", nodedb_types::Surrogate::new(42)),
        None
    );
    csr.add_edge("a", "L", "y")
        .expect("a later node takes the freed id");
    csr.compact().expect("compact");
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 2);
}

#[test]
fn withdrawing_a_node_that_is_not_the_newest_is_refused() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_node_label("x", "Person").expect("label x");
    csr.remove_node_label("x", "Person");
    csr.add_edge("a", "L", "b").expect("edge");
    assert!(matches!(
        csr.withdraw_newest_node("x"),
        Err(GraphError::WithdrawRefused { .. })
    ));
    assert!(csr.contains_node("x"));
}

#[test]
fn withdrawing_a_node_with_an_edge_is_refused() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").expect("edge");
    assert!(matches!(
        csr.withdraw_newest_node("b"),
        Err(GraphError::WithdrawRefused { .. })
    ));
}

#[test]
fn withdrawing_the_newest_unused_node_label_frees_its_slot() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_node_label("x", "Person").expect("label");
    csr.remove_node_label("x", "Person");
    csr.withdraw_newest_node_label("Person").expect("withdraw");
    assert!(!csr.has_node_label_name("Person"));
}

#[test]
fn withdrawing_a_carried_node_label_is_refused() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_node_label("x", "Person").expect("label");
    assert!(matches!(
        csr.withdraw_newest_node_label("Person"),
        Err(GraphError::WithdrawRefused { .. })
    ));
}

#[test]
fn restoring_a_surrogate_unbinds_the_one_a_write_set() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "L", "b", "c")
        .expect("edge");
    csr.set_node_surrogate("c", "a", nodedb_types::Surrogate::new(5));
    csr.restore_node_surrogate("c", "a", 0);
    assert_eq!(csr.node_surrogate("c", "a"), None);
    assert_eq!(
        csr.node_id_for_surrogate("c", nodedb_types::Surrogate::new(5)),
        None
    );
}

#[test]
fn default_empty_edge_ids_keep_zero_csr_overhead() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_in_collection("a", "KNOWS", "b", "social")
        .unwrap();
    csr.add_edge_in_collection("b", "KNOWS", "c", "social")
        .unwrap();
    assert!(!csr.has_parallel_edge_ids());
    assert!(csr.out_edge_ids.is_none());
    assert!(csr.in_edge_ids.is_none());
    assert!(csr.buffer_out_edge_ids.iter().all(Vec::is_empty));
    csr.compact().unwrap();
    assert!(!csr.has_parallel_edge_ids());
    assert!(csr.out_edge_ids.is_none());
    assert!(csr.in_edge_ids.is_none());
}

#[test]
fn parallel_edges_coexist_and_delete_independently() {
    let mut csr = CsrIndex::new(test_memory());
    csr.put_edge_with_id_in_collection("a", "BUYS", "b", "p-1", "orders", 10.0)
        .unwrap();
    csr.put_edge_with_id_in_collection("a", "BUYS", "b", "p-2", "orders", 2.5)
        .unwrap();
    csr.put_edge_in_collection("a", "BUYS", "b", "orders", 5.0)
        .unwrap();
    assert!(csr.has_parallel_edge_ids());
    assert_eq!(csr.neighbors("a", &["BUYS"], Direction::Out).len(), 3);
    assert_eq!(
        csr.edge_weight_in_collection_with_id("a", "BUYS", "b", "p-1", "orders"),
        Some(10.0)
    );
    assert_eq!(
        csr.edge_weight_in_collection_with_id("a", "BUYS", "b", "p-2", "orders"),
        Some(2.5)
    );
    assert_eq!(
        csr.edge_weight_in_collection("a", "BUYS", "b", "orders"),
        Some(5.0)
    );

    csr.compact().unwrap();
    assert_eq!(csr.neighbors("a", &["BUYS"], Direction::Out).len(), 3);

    let bytes = csr.checkpoint_to_bytes().unwrap();
    let mut restored = CsrIndex::from_checkpoint(&bytes, test_memory())
        .unwrap()
        .unwrap();
    assert!(restored.has_parallel_edge_ids());
    assert_eq!(restored.neighbors("a", &["BUYS"], Direction::Out).len(), 3);

    // Delete only p-1; p-2 and default "" edge stay live.
    restored.remove_edge_with_id_in_collection("a", "BUYS", "b", "p-1", "orders");
    assert_eq!(
        restored.edge_weight_in_collection_with_id("a", "BUYS", "b", "p-1", "orders"),
        None
    );
    assert_eq!(
        restored.edge_weight_in_collection_with_id("a", "BUYS", "b", "p-2", "orders"),
        Some(2.5)
    );
    assert_eq!(
        restored.edge_weight_in_collection("a", "BUYS", "b", "orders"),
        Some(5.0)
    );
    assert_eq!(restored.neighbors("a", &["BUYS"], Direction::Out).len(), 2);

    // Delete default "" edge; only p-2 remains.
    restored.remove_edge_in_collection("a", "BUYS", "b", "orders");
    assert_eq!(restored.neighbors("a", &["BUYS"], Direction::Out).len(), 1);
    restored.compact().unwrap();
    assert_eq!(
        restored.edge_weight_in_collection_with_id("a", "BUYS", "b", "p-2", "orders"),
        Some(2.5)
    );
}

#[test]
fn re_adding_a_deleted_compacted_weighted_edge_uses_new_weight() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge_weighted_in_collection("a", "L", "b", "c", 2.5)
        .expect("weighted add");
    csr.compact().expect("compact");
    csr.remove_edge_in_collection("a", "L", "b", "c");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), None);

    csr.add_edge_weighted_in_collection("a", "L", "b", "c", 9.0)
        .expect("re-add with new weight");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(9.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);

    csr.compact().expect("re-compact");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(9.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);

    // Deleting a weighted compacted edge and re-adding via unweighted add_edge resets weight to 1.0.
    csr.remove_edge_in_collection("a", "L", "b", "c");
    csr.add_edge_in_collection("a", "L", "b", "c")
        .expect("re-add unweighted");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(1.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);

    csr.compact().expect("compact unweighted");
    assert_eq!(csr.edge_weight_in_collection("a", "L", "b", "c"), Some(1.0));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}

#[test]
fn re_adding_a_deleted_unweighted_compacted_edge_with_weight_enables_weights() {
    let mut csr = CsrIndex::new(test_memory());
    csr.add_edge("a", "L", "b").expect("unweighted add");
    csr.compact().expect("compact");
    csr.remove_edge("a", "L", "b");

    csr.add_edge_weighted("a", "L", "b", 7.5)
        .expect("re-add weighted");
    assert_eq!(csr.edge_weight("a", "L", "b"), Some(7.5));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);

    csr.compact().expect("re-compact");
    assert_eq!(csr.edge_weight("a", "L", "b"), Some(7.5));
    assert_eq!(csr.neighbors("a", &[], Direction::Out).len(), 1);
}
