use super::*;

fn key(coll: &str) -> GraphCollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

#[test]
fn node_label_set_then_remove_resolves_last_writer() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_node_labels_set(key("g"), "n1", &["Person".to_string()])
        .unwrap();
    overlay
        .stage_node_labels_remove(key("g"), "n1", &["Person".to_string()])
        .unwrap();
    let delta = overlay.labels_delta(&key("g"), "n1").unwrap().unwrap();
    assert!(delta.added.is_empty());
    assert!(delta.removed.contains("Person"));
}
