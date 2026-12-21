use super::*;

fn key(coll: &str) -> GraphCollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

#[test]
fn stage_edge_put_then_visible_for_src() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![1, 2])
        .unwrap();
    let out = overlay.edges_for_src(&key("g"), "a").unwrap();
    assert_eq!(
        out,
        vec![("knows".to_string(), "b".to_string(), vec![1u8, 2u8])]
    );
    assert!(
        !overlay
            .is_edge_tombstoned(&key("g"), "a", "knows", "b")
            .unwrap()
    );
}

#[test]
fn stage_edge_delete_tombstones_and_clears_put() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![1])
        .unwrap();
    overlay
        .stage_edge_delete(key("g"), "a", "knows", "b")
        .unwrap();
    assert!(
        overlay
            .is_edge_tombstoned(&key("g"), "a", "knows", "b")
            .unwrap()
    );
    assert!(overlay.edges_for_src(&key("g"), "a").unwrap().is_empty());
}

#[test]
fn stage_put_after_delete_clears_tombstone() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(key("g"), "a", "knows", "b")
        .unwrap();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![9])
        .unwrap();
    assert!(
        !overlay
            .is_edge_tombstoned(&key("g"), "a", "knows", "b")
            .unwrap()
    );
    assert_eq!(overlay.edges_for_src(&key("g"), "a").unwrap().len(), 1);
}

#[test]
fn edges_for_dst_returns_in_edges() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(key("g"), "a", "knows", "b", vec![])
        .unwrap();
    let out = overlay.edges_for_dst(&key("g"), "b").unwrap();
    assert_eq!(
        out,
        vec![("knows".to_string(), "a".to_string(), Vec::new())]
    );
}
