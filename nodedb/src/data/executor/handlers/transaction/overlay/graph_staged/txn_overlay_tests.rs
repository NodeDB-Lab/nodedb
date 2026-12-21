use super::*;
use crate::types::{DatabaseId, TenantId};

fn key(coll: &str) -> GraphCollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

#[test]
fn rollback_to_restores_edge_put_added_after_marker() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![1])
        .unwrap();
    let marker = overlay.journal_len();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "c", vec![2])
        .unwrap();

    // Before rollback both edges are visible.
    assert_eq!(overlay.edges_for_src(&key("g"), "a").unwrap().len(), 2);

    overlay.rollback_to(marker).unwrap();

    // Post-savepoint edge A→C is gone; A→B (staged before the marker)
    // remains.
    let out = overlay.edges_for_src(&key("g"), "a").unwrap();
    assert_eq!(out, vec![("knows".to_string(), "b".to_string(), vec![1u8])]);
    assert_eq!(overlay.journal_len(), marker);
}

#[test]
fn rollback_to_restores_prior_props_for_reoverwritten_edge() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![1])
        .unwrap();
    let marker = overlay.journal_len();
    // Overwrite the SAME edge slot after the marker: a naive drop would
    // lose the pre-marker props entirely.
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![9, 9])
        .unwrap();

    overlay.rollback_to(marker).unwrap();

    let out = overlay.edges_for_src(&key("g"), "a").unwrap();
    assert_eq!(out, vec![("knows".to_string(), "b".to_string(), vec![1u8])]);
}

#[test]
fn rollback_to_restores_tombstone_cleared_by_reput() {
    // Cross-set clearing: tombstone an edge, mark, re-add it (which clears
    // the tombstone). Rollback must restore BOTH sets: the edge put goes
    // away AND the tombstone comes back.
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(key("g"), "a", "knows", "b")
        .unwrap();
    let marker = overlay.journal_len();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![7])
        .unwrap();
    assert!(
        !overlay
            .is_edge_tombstoned(&key("g"), "a", "knows", "b")
            .unwrap()
    );

    overlay.rollback_to(marker).unwrap();

    assert!(
        overlay
            .is_edge_tombstoned(&key("g"), "a", "knows", "b")
            .unwrap(),
        "rollback must restore the pre-marker tombstone the re-put cleared"
    );
    assert_eq!(overlay.edges_for_src(&key("g"), "a").unwrap().len(), 0);
}

#[test]
fn rollback_to_restores_put_cleared_by_delete() {
    // Symmetric cross-set case: put an edge, mark, delete it (clears the
    // put, adds a tombstone). Rollback restores the put and drops the
    // tombstone.
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![5])
        .unwrap();
    let marker = overlay.journal_len();
    overlay
        .stage_edge_delete(key("g"), "a", "knows", "b")
        .unwrap();

    overlay.rollback_to(marker).unwrap();

    assert!(
        !overlay
            .is_edge_tombstoned(&key("g"), "a", "knows", "b")
            .unwrap()
    );
    let out = overlay.edges_for_src(&key("g"), "a").unwrap();
    assert_eq!(out, vec![("knows".to_string(), "b".to_string(), vec![5u8])]);
}

#[test]
fn rollback_to_restores_prior_node_label_delta() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_node_labels_set(key("g"), "n1", &["Person".to_string()])
        .unwrap();
    let marker = overlay.journal_len();
    // After the marker: remove Person and add Robot.
    overlay
        .stage_node_labels_remove(key("g"), "n1", &["Person".to_string()])
        .unwrap();
    overlay
        .stage_node_labels_set(key("g"), "n1", &["Robot".to_string()])
        .unwrap();

    overlay.rollback_to(marker).unwrap();

    let delta = overlay.labels_delta(&key("g"), "n1").unwrap().unwrap();
    assert!(delta.added.contains("Person"));
    assert!(!delta.added.contains("Robot"));
    assert!(delta.removed.is_empty());
}

#[test]
fn rollback_to_removes_node_delta_absent_at_marker() {
    let mut overlay = GraphTxnOverlay::new();
    let marker = overlay.journal_len();
    overlay
        .stage_node_labels_set(key("g"), "n1", &["Person".to_string()])
        .unwrap();

    overlay.rollback_to(marker).unwrap();

    assert!(overlay.labels_delta(&key("g"), "n1").unwrap().is_none());
}

#[test]
fn rollback_to_current_len_is_noop() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![1])
        .unwrap();
    let marker = overlay.journal_len();
    overlay.rollback_to(marker).unwrap();
    assert_eq!(overlay.edges_for_src(&key("g"), "a").unwrap().len(), 1);
}
