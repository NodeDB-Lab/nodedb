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
#[path = "bindings_tests.rs"]
mod tests;
