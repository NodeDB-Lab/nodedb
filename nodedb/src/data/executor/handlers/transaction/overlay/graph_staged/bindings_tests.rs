use super::*;
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::data::executor::handlers::transaction::overlay::EdgeValidTime;
use crate::types::{DatabaseId, TenantId};

fn key(coll: &str) -> GraphCollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

#[test]
fn stage_edge_put_bound_records_both_endpoints_and_live_edges() {
    let mut overlay = GraphTxnOverlay::new();
    let g = key("g");
    assert!(!overlay.has_live_edges(&g));

    overlay
        .stage_edge_put_bound(
            g.clone(),
            ("alice", "knows", "bob"),
            (Surrogate::new(10), Surrogate::new(20)),
            Vec::new(),
            EdgeValidTime::default(),
        )
        .unwrap();

    assert!(overlay.has_live_edges(&g));
    assert_eq!(
        overlay.node_id_for_surrogate(&g, Surrogate::new(10)),
        Some("alice")
    );
    assert_eq!(
        overlay.node_id_for_surrogate(&g, Surrogate::new(20)),
        Some("bob")
    );
    assert_eq!(
        overlay.node_surrogate(&g, "alice"),
        Some(Surrogate::new(10))
    );
    assert_eq!(overlay.node_surrogate(&g, "bob"), Some(Surrogate::new(20)));
    assert_eq!(overlay.node_surrogate(&key("other"), "alice"), None);

    // Deleting the only staged edge leaves no live edges.
    overlay
        .stage_edge_delete(g.clone(), "alice", "knows", "bob")
        .unwrap();
    assert!(!overlay.has_live_edges(&g));
}

#[test]
fn rollback_to_undoes_post_savepoint_node_bindings_and_restores_prior() {
    let mut overlay = GraphTxnOverlay::new();
    let g = key("g");
    overlay
        .stage_edge_put_bound(
            g.clone(),
            ("a", "knows", "b"),
            (Surrogate::new(1), Surrogate::new(2)),
            Vec::new(),
            EdgeValidTime::default(),
        )
        .unwrap();
    let marker = overlay.journal_len();

    // Add a new binding and rebind an existing node after the savepoint.
    overlay
        .stage_edge_put_bound(
            g.clone(),
            ("a", "knows", "c"),
            (Surrogate::new(99), Surrogate::new(3)),
            Vec::new(),
            EdgeValidTime::default(),
        )
        .unwrap();
    assert_eq!(overlay.node_surrogate(&g, "a"), Some(Surrogate::new(99)));
    assert_eq!(overlay.node_id_for_surrogate(&g, Surrogate::new(1)), None);
    assert_eq!(
        overlay.node_id_for_surrogate(&g, Surrogate::new(3)),
        Some("c")
    );

    overlay.rollback_to(marker).unwrap();

    assert_eq!(overlay.node_surrogate(&g, "a"), Some(Surrogate::new(1)));
    assert_eq!(
        overlay.node_id_for_surrogate(&g, Surrogate::new(1)),
        Some("a")
    );
    assert_eq!(overlay.node_id_for_surrogate(&g, Surrogate::new(99)), None);
    assert_eq!(overlay.node_surrogate(&g, "c"), None);
    assert_eq!(overlay.node_id_for_surrogate(&g, Surrogate::new(3)), None);
    assert_eq!(overlay.node_surrogate(&g, "b"), Some(Surrogate::new(2)));
}

#[test]
fn spilled_binding_journal_rolls_back_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let mut overlay =
        GraphTxnOverlay::with_spill(SpillSpace::new(dir.path().join("t"), "graph", 0));
    let g = key("g");
    overlay
        .stage_edge_put_bound(
            g.clone(),
            ("a", "knows", "b"),
            (Surrogate::new(10), Surrogate::new(20)),
            Vec::new(),
            EdgeValidTime::default(),
        )
        .unwrap();
    let marker = overlay.journal_len();
    overlay
        .stage_edge_put_bound(
            g.clone(),
            ("b", "knows", "c"),
            (Surrogate::new(20), Surrogate::new(30)),
            Vec::new(),
            EdgeValidTime::default(),
        )
        .unwrap();
    assert_eq!(overlay.node_surrogate(&g, "c"), Some(Surrogate::new(30)));

    overlay.rollback_to(marker).unwrap();

    assert_eq!(overlay.node_surrogate(&g, "a"), Some(Surrogate::new(10)));
    assert_eq!(overlay.node_surrogate(&g, "b"), Some(Surrogate::new(20)));
    assert_eq!(overlay.node_surrogate(&g, "c"), None);
    assert_eq!(overlay.node_id_for_surrogate(&g, Surrogate::new(30)), None);
    assert!(overlay.has_live_edges(&g));
}
