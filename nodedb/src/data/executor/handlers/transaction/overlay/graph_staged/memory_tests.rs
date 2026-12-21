use super::super::types::GraphCollKey;
use super::*;
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::types::{DatabaseId, TenantId};

fn key(coll: &str) -> GraphCollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

#[test]
fn hot_bytes_counts_staged_edges() {
    let mut overlay = GraphTxnOverlay::new();
    assert_eq!(overlay.hot_bytes(), 0);
    overlay
        .stage_edge_put(key("g"), "a", "l", "b", vec![1, 2, 3])
        .unwrap();
    assert!(overlay.hot_bytes() > 0);
}

#[test]
fn spilled_edges_and_labels_read_back_and_roll_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut overlay =
        GraphTxnOverlay::with_spill(SpillSpace::new(dir.path().join("t"), "graph", 0));
    let g = key("g");
    for n in 0..40u32 {
        overlay
            .stage_edge_put(g.clone(), "a", "knows", &format!("n{n}"), vec![n as u8])
            .unwrap();
    }
    overlay
        .stage_node_labels_set(g.clone(), "a", &["Person".to_string()])
        .unwrap();
    let marker = overlay.journal_len();
    overlay
        .stage_edge_delete(g.clone(), "a", "knows", "n3")
        .unwrap();
    overlay
        .stage_edge_put(g.clone(), "z", "knows", "a", vec![9])
        .unwrap();
    overlay
        .stage_node_labels_remove(g.clone(), "a", &["Person".to_string()])
        .unwrap();
    assert!(overlay.spilled_heap_bytes() > 0);

    assert_eq!(overlay.edges_for_src(&g, "a").unwrap().len(), 39);
    assert!(overlay.is_edge_tombstoned(&g, "a", "knows", "n3").unwrap());
    assert_eq!(overlay.edges_for_dst(&g, "a").unwrap().len(), 1);
    assert!(
        overlay
            .labels_delta(&g, "a")
            .unwrap()
            .unwrap()
            .removed
            .contains("Person")
    );

    overlay.rollback_to(marker).unwrap();

    assert_eq!(overlay.edges_for_src(&g, "a").unwrap().len(), 40);
    assert!(!overlay.is_edge_tombstoned(&g, "a", "knows", "n3").unwrap());
    assert!(overlay.edges_for_dst(&g, "a").unwrap().is_empty());
    let delta = overlay.labels_delta(&g, "a").unwrap().unwrap();
    assert!(delta.added.contains("Person"));
    assert!(delta.removed.is_empty());
}
