// SPDX-License-Identifier: BUSL-1.1

//! Per-collection node<->surrogate bindings for [`GraphTxnOverlay`].
//!
//! Edge staging records each endpoint's `(node_id, surrogate)` pair so
//! in-transaction RAG fusion reads resolve staged nodes before COMMIT.

use nodedb_types::Surrogate;

use super::txn_overlay::{GraphOverlayUndo, GraphTxnOverlay};
use super::types::GraphCollKey;

impl GraphTxnOverlay {
    /// Stage a `(node_id, surrogate)` binding in `coll_key` with savepoint
    /// undo tracking. `Surrogate::ZERO` is ignored.
    pub fn stage_node_binding(
        &mut self,
        coll_key: &GraphCollKey,
        node_id: &str,
        surrogate: Surrogate,
    ) -> crate::Result<()> {
        self.guard()?;
        let raw = surrogate.as_u32();
        if raw == 0 {
            return Ok(());
        }
        let already_bound = self.collections.get(coll_key).is_some_and(|overlay| {
            overlay.node_to_surrogate.get(node_id) == Some(&raw)
                && overlay.surrogate_to_node.get(&raw).map(String::as_str) == Some(node_id)
        });
        if already_bound {
            return Ok(());
        }
        let prev_surrogate = self
            .collections
            .get(coll_key)
            .and_then(|overlay| overlay.node_to_surrogate.get(node_id).copied());
        let prev_node = self
            .collections
            .get(coll_key)
            .and_then(|overlay| overlay.surrogate_to_node.get(&raw).cloned());
        self.journal.push(GraphOverlayUndo::NodeBinding {
            coll_key: coll_key.clone(),
            node_id: node_id.to_string(),
            surrogate: raw,
            prev_surrogate,
            prev_node: prev_node.clone(),
        });
        let overlay = self.collections.entry(coll_key.clone()).or_default();
        if let Some(old_s) = prev_surrogate {
            overlay.surrogate_to_node.remove(&old_s);
        }
        if let Some(old_n) = prev_node {
            overlay.node_to_surrogate.remove(&old_n);
        }
        overlay.node_to_surrogate.insert(node_id.to_string(), raw);
        overlay.surrogate_to_node.insert(raw, node_id.to_string());
        self.spill_past_threshold()
    }

    /// Node name bound to `surrogate` by a staged edge put in `coll_key`.
    pub fn node_id_for_surrogate(
        &self,
        coll_key: &GraphCollKey,
        surrogate: Surrogate,
    ) -> Option<&str> {
        if self.poisoned.is_some() || surrogate == Surrogate::ZERO {
            return None;
        }
        self.collections
            .get(coll_key)?
            .surrogate_to_node
            .get(&surrogate.as_u32())
            .map(String::as_str)
    }

    /// Surrogate bound to `node` by a staged edge put in `coll_key`.
    pub fn node_surrogate(&self, coll_key: &GraphCollKey, node: &str) -> Option<Surrogate> {
        if self.poisoned.is_some() {
            return None;
        }
        self.collections
            .get(coll_key)?
            .node_to_surrogate
            .get(node)
            .copied()
            .filter(|&raw| raw != 0)
            .map(Surrogate::new)
    }
}

#[cfg(test)]
mod tests {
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
}
