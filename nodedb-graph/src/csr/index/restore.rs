// SPDX-License-Identifier: Apache-2.0

//! Exact edge writes, and the reversal primitives a rollback of a graph
//! write uses.
//!
//! A rollback puts the index back to what it held before the write: the
//! edge's presence and weight, each node surrogate the write rebound, and
//! each node or node label the write interned. Interning appends, so a
//! rollback withdraws the newest entry first and refuses any other.

use super::types::CsrIndex;
use crate::GraphError;
use crate::csr::rebuild::journal::{CsrWriteOp, OpOutcome};

impl CsrIndex {
    /// Weight of the live `(src, label, dst, "")` edge in `collection`.
    pub fn edge_weight_in_collection(
        &self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
    ) -> Option<f64> {
        self.edge_weight_in_collection_with_id(src, label, dst, "", collection)
    }

    /// Weight of the live `(src, label, dst, edge_id)` edge in `collection`,
    /// `None` when not live.
    pub fn edge_weight_in_collection_with_id(
        &self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
    ) -> Option<f64> {
        let src_id = *self.node_to_id.get(src)?;
        let dst_id = *self.node_to_id.get(dst)?;
        let label_id = *self.label_to_id.get(label)?;
        let coll_id = *self.collection_to_id.get(collection)?;
        let eid_id = self.edge_id_index(edge_id)?;
        let idx = src_id as usize;

        if let (Some(edges), Some(colls)) = (
            self.buffer_out.get(idx),
            self.buffer_out_collections.get(idx),
        ) {
            let eids = self.buffer_out_edge_ids.get(idx);
            let position = edges.iter().enumerate().position(|(k, &(l, d))| {
                l == label_id
                    && d == dst_id
                    && colls[k] == coll_id
                    && (!self.has_edge_ids
                        || eids.and_then(|e| e.get(k)).copied().unwrap_or(0) == eid_id)
            });
            if let Some(k) = position {
                let weight = if self.has_weights {
                    self.buffer_out_weights
                        .get(idx)
                        .and_then(|weights| weights.get(k))
                        .copied()
                        .unwrap_or(1.0)
                } else {
                    1.0
                };
                return Some(weight);
            }
        }

        if self
            .deleted_edges
            .contains(&(src_id, label_id, dst_id, coll_id, eid_id))
            || idx + 1 >= self.out_offsets.len()
        {
            return None;
        }
        let start = self.out_offsets[idx] as usize;
        let end = self.out_offsets[idx + 1] as usize;
        (start..end)
            .find(|&i| {
                self.out_labels[i] == label_id
                    && self.out_targets[i] == dst_id
                    && self.out_collections.get(i).copied().unwrap_or(0) == coll_id
                    && self.dense_out_edge_id(i) == eid_id
            })
            .map(|i| self.out_edge_weight(i))
    }

    /// Make the `(src, label, dst, "")` edge in `collection` live with `weight`.
    pub fn put_edge_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        weight: f64,
    ) -> Result<Option<f64>, GraphError> {
        self.put_edge_with_id_in_collection(src, label, dst, "", collection, weight)
    }

    /// Make the `(src, label, dst, edge_id)` edge in `collection` live with `weight`.
    pub fn put_edge_with_id_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
        weight: f64,
    ) -> Result<Option<f64>, GraphError> {
        let result = self.apply_put_edge(src, label, dst, collection, edge_id, weight);
        self.journal_record(
            || CsrWriteOp::PutEdge {
                src: src.to_string(),
                label: label.to_string(),
                dst: dst.to_string(),
                collection: collection.to_string(),
                edge_id: edge_id.to_string(),
                weight,
            },
            OpOutcome::of(&result),
        );
        result
    }

    /// The edge put itself, unjournaled.
    pub(crate) fn apply_put_edge(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        edge_id: &str,
        weight: f64,
    ) -> Result<Option<f64>, GraphError> {
        let prior = self.edge_weight_in_collection_with_id(src, label, dst, edge_id, collection);
        match prior {
            Some(current) if current == weight => return Ok(prior),
            Some(_) => self.apply_remove_edge(src, label, dst, collection, edge_id),
            None => {}
        }
        let src_id = self.ensure_node(src)?;
        let dst_id = self.ensure_node(dst)?;
        let label_id = self.ensure_label(label)?;
        let coll_id = self.ensure_collection(collection);
        if !edge_id.is_empty() && !self.has_edge_ids {
            self.enable_edge_ids();
        }
        let eid_id = self.ensure_edge_id(edge_id);
        if weight != 1.0 && !self.has_weights {
            self.enable_weights();
        }
        // A deleted dense copy stays deleted: the live copy is the buffer one.
        // With no dense copy, a deletion mark names this edge only, so it goes.
        if !self.dense_has_edge(src_id, label_id, dst_id, coll_id, eid_id) {
            self.deleted_edges
                .remove(&(src_id, label_id, dst_id, coll_id, eid_id));
        }
        self.push_buffer_edge(src_id, dst_id, label_id, coll_id, eid_id, weight);
        Ok(prior)
    }

    /// Put the simple edge back to `prior`: live with that weight, or absent when `None`.
    pub fn restore_edge_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        prior: Option<f64>,
    ) -> Result<(), GraphError> {
        self.restore_edge_with_id_in_collection(src, label, dst, "", collection, prior)
    }

    /// Put the `(src, label, dst, edge_id)` edge back to `prior`.
    pub fn restore_edge_with_id_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
        prior: Option<f64>,
    ) -> Result<(), GraphError> {
        match prior {
            Some(weight) => self
                .put_edge_with_id_in_collection(src, label, dst, edge_id, collection, weight)
                .map(drop),
            None => {
                self.remove_edge_with_id_in_collection(src, label, dst, edge_id, collection);
                Ok(())
            }
        }
    }

    /// Put `(collection, node)`'s surrogate back to `prior`, `0` for none.
    pub fn restore_node_surrogate(&mut self, collection: &str, node: &str, prior: u32) {
        self.apply_restore_node_surrogate(collection, node, prior);
        self.journal_record(
            || CsrWriteOp::RestoreNodeSurrogate {
                collection: collection.to_string(),
                node: node.to_string(),
                prior,
            },
            OpOutcome::Applied,
        );
    }

    /// The surrogate restore itself, unjournaled.
    pub(crate) fn apply_restore_node_surrogate(
        &mut self,
        collection: &str,
        node: &str,
        prior: u32,
    ) {
        let Some(&id) = self.node_to_id.get(node) else {
            return;
        };
        let cid = if prior == 0 {
            let Some(cid) = self.collection_id(collection) else {
                return;
            };
            cid
        } else {
            self.ensure_collection(collection)
        };
        let current = self
            .collection_surrogates
            .get(&(cid, id))
            .copied()
            .unwrap_or(0);
        if current == prior {
            return;
        }
        if prior == 0 {
            self.collection_surrogates.remove(&(cid, id));
        } else {
            self.collection_surrogates.insert((cid, id), prior);
        }
        if current != 0 && self.surrogate_to_local.get(&current) == Some(&(cid, id)) {
            self.surrogate_to_local.remove(&current);
        }
        if prior != 0 {
            self.surrogate_to_local.insert(prior, (cid, id));
        }
    }

    /// Whether the node label `label` is interned.
    pub fn has_node_label_name(&self, label: &str) -> bool {
        self.node_label_to_id.contains_key(label)
    }

    /// How many distinct node label names are interned. Each holds one bit
    /// of the label bitset until it is withdrawn.
    pub fn node_label_name_count(&self) -> usize {
        self.node_label_names.len()
    }

    /// Withdraw `node`, which a rolled-back write interned.
    ///
    /// An absent node is a no-op. The node must be the newest one, with no
    /// edge and no label: withdrawing any other would renumber or orphan live
    /// state, so that is refused.
    pub fn withdraw_newest_node(&mut self, node: &str) -> Result<(), GraphError> {
        let result = self.apply_withdraw_newest_node(node);
        self.journal_record(
            || CsrWriteOp::WithdrawNewestNode {
                node: node.to_string(),
            },
            OpOutcome::of(&result),
        );
        result
    }

    /// The node withdraw itself, unjournaled.
    pub(crate) fn apply_withdraw_newest_node(&mut self, node: &str) -> Result<(), GraphError> {
        let Some(&id) = self.node_to_id.get(node) else {
            return Ok(());
        };
        let idx = id as usize;
        let newest = idx + 1 == self.id_to_node.len();
        let no_buffered_edge = self.buffer_out.get(idx).is_none_or(Vec::is_empty)
            && self.buffer_in.get(idx).is_none_or(Vec::is_empty);
        let empty_range = |offsets: &[u32]| match (offsets.get(idx), offsets.get(idx + 1)) {
            (Some(start), Some(end)) => start == end,
            _ => true,
        };
        let no_dense_edge =
            empty_range(self.out_offsets.as_slice()) && empty_range(self.in_offsets.as_slice());
        let unlabeled = self.node_label_bits.get(idx).copied().unwrap_or(0) == 0;
        if !(newest && no_buffered_edge && no_dense_edge && unlabeled) {
            return Err(GraphError::WithdrawRefused {
                kind: "node",
                name: node.to_string(),
            });
        }

        self.node_to_id.remove(node);
        if let Some(removed) = self.id_to_node.pop() {
            self.remove_interned_string(&removed);
        }
        // Offsets hold one entry more than there are nodes.
        if self.out_offsets.len() > idx + 1 {
            self.out_offsets.pop();
        }
        if self.in_offsets.len() > idx + 1 {
            self.in_offsets.pop();
        }
        self.buffer_out.truncate(idx);
        self.buffer_in.truncate(idx);
        self.buffer_out_weights.truncate(idx);
        self.buffer_in_weights.truncate(idx);
        self.buffer_out_edge_ids.truncate(idx);
        self.buffer_in_edge_ids.truncate(idx);
        self.buffer_out_collections.truncate(idx);
        self.buffer_in_collections.truncate(idx);
        self.node_label_bits.truncate(idx);
        self.collection_surrogates
            .retain(|&(_, local), _| local != id);
        self.surrogate_to_local
            .retain(|_, &mut (_, local)| local != id);
        // The id goes back to the pool: no deletion mark may name it.
        self.deleted_edges
            .retain(|&(src, _, dst, _, _)| src != id && dst != id);
        self.access_counts.truncate(idx);
        Ok(())
    }

    /// Withdraw the node label `label`, which a rolled-back write interned.
    ///
    /// An absent label is a no-op. The label must be the newest one and no
    /// node may carry it, or the withdraw is refused.
    pub fn withdraw_newest_node_label(&mut self, label: &str) -> Result<(), GraphError> {
        let result = self.apply_withdraw_newest_node_label(label);
        self.journal_record(
            || CsrWriteOp::WithdrawNewestNodeLabel {
                label: label.to_string(),
            },
            OpOutcome::of(&result),
        );
        result
    }

    /// The node-label withdraw itself, unjournaled.
    pub(crate) fn apply_withdraw_newest_node_label(
        &mut self,
        label: &str,
    ) -> Result<(), GraphError> {
        let Some(&id) = self.node_label_to_id.get(label) else {
            return Ok(());
        };
        let newest = usize::from(id) + 1 == self.node_label_names.len();
        let bit = 1u64 << id;
        let carried = self.node_label_bits.iter().any(|bits| bits & bit != 0);
        if !newest || carried {
            return Err(GraphError::WithdrawRefused {
                kind: "node label",
                name: label.to_string(),
            });
        }
        self.node_label_to_id.remove(label);
        if let Some(removed) = self.node_label_names.pop() {
            self.remove_interned_string(&removed);
        }
        Ok(())
    }
}
