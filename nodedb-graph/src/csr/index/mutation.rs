// SPDX-License-Identifier: Apache-2.0

//! Edge insert / remove paths and node-edge cleanup.

use super::types::CsrIndex;
use crate::csr::rebuild::journal::{CsrWriteOp, OpOutcome};

impl CsrIndex {
    /// Incrementally add an unweighted simple edge (`edge_id = ""`).
    pub fn add_edge(&mut self, src: &str, label: &str, dst: &str) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, "", "", 1.0, false)
    }

    /// Incrementally add an unweighted parallel edge with an explicit `edge_id`.
    pub fn add_edge_with_id(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, "", edge_id, 1.0, false)
    }

    /// Add an unweighted simple edge (`edge_id = ""`) scoped to `collection`.
    pub fn add_edge_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, collection, "", 1.0, false)
    }

    /// Add an unweighted parallel edge with `edge_id` scoped to `collection`.
    pub fn add_edge_with_id_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, collection, edge_id, 1.0, false)
    }

    /// Add a weighted simple edge scoped to `collection`.
    pub fn add_edge_weighted_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        weight: f64,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, collection, "", weight, weight != 1.0)
    }

    /// Add a weighted parallel edge with `edge_id` scoped to `collection`.
    pub fn add_edge_weighted_with_id_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
        weight: f64,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, collection, edge_id, weight, weight != 1.0)
    }

    /// Add a stored edge record (`edge_id = ""`) scoped to `collection`.
    pub fn insert_record_edge(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        properties: &[u8],
    ) -> Result<(), crate::GraphError> {
        self.insert_record_edge_with_id(src, label, dst, "", collection, properties)
    }

    /// Add a stored edge record with explicit `edge_id` scoped to `collection`.
    pub fn insert_record_edge_with_id(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
        properties: &[u8],
    ) -> Result<(), crate::GraphError> {
        let weight = crate::csr::weights::extract_weight_from_properties(properties);
        self.add_edge_weighted_with_id_in_collection(src, label, dst, edge_id, collection, weight)
    }

    /// Incrementally add a weighted simple edge (`edge_id = ""`).
    pub fn add_edge_weighted(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        weight: f64,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, "", "", weight, weight != 1.0)
    }

    /// Incrementally add a weighted parallel edge with `edge_id`.
    pub fn add_edge_weighted_with_id(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        weight: f64,
    ) -> Result<(), crate::GraphError> {
        self.add_edge_internal(src, label, dst, "", edge_id, weight, weight != 1.0)
    }

    #[allow(clippy::too_many_arguments)]
    fn add_edge_internal(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        edge_id: &str,
        weight: f64,
        force_weights: bool,
    ) -> Result<(), crate::GraphError> {
        let result =
            self.apply_add_edge(src, label, dst, collection, edge_id, weight, force_weights);
        self.journal_record(
            || CsrWriteOp::AddEdge {
                src: src.to_string(),
                label: label.to_string(),
                dst: dst.to_string(),
                collection: collection.to_string(),
                edge_id: edge_id.to_string(),
                weight,
                force_weights,
            },
            OpOutcome::of(&result),
        );
        result
    }

    /// The edge insert itself, unjournaled.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_add_edge(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        edge_id: &str,
        weight: f64,
        force_weights: bool,
    ) -> Result<(), crate::GraphError> {
        let src_id = self.ensure_node(src)?;
        let dst_id = self.ensure_node(dst)?;
        let label_id = self.ensure_label(label)?;
        let collection_id = self.ensure_collection(collection);
        if !edge_id.is_empty() && !self.has_edge_ids {
            self.enable_edge_ids();
        }
        let eid_id = self.ensure_edge_id(edge_id);

        let edge_key = (src_id, label_id, dst_id, collection_id, eid_id);
        if self.buffer_has_out_edge(src_id, label_id, dst_id, collection_id, eid_id) {
            return Ok(());
        }
        let in_dense = self.dense_has_edge(src_id, label_id, dst_id, collection_id, eid_id);
        if in_dense && !self.deleted_edges.contains(&edge_key) {
            return Ok(());
        }

        if force_weights && !self.has_weights {
            self.enable_weights();
        }

        self.push_buffer_edge(src_id, dst_id, label_id, collection_id, eid_id, weight);
        // Keep the deleted dense copy tombstoned so the buffer entry is the sole live copy.
        if !in_dense {
            self.deleted_edges.remove(&edge_key);
        }
        Ok(())
    }

    pub(crate) fn buffer_has_out_edge(
        &self,
        src_id: u32,
        label_id: u32,
        dst_id: u32,
        collection_id: u32,
        eid_id: u32,
    ) -> bool {
        let s = src_id as usize;
        let out = &self.buffer_out[s];
        let out_colls = &self.buffer_out_collections[s];
        out.iter().enumerate().any(|(k, &(l, d))| {
            l == label_id
                && d == dst_id
                && out_colls[k] == collection_id
                && (!self.has_edge_ids || self.buffer_out_edge_ids[s][k] == eid_id)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn push_buffer_edge(
        &mut self,
        src_id: u32,
        dst_id: u32,
        label_id: u32,
        collection_id: u32,
        eid_id: u32,
        weight: f64,
    ) {
        use std::mem::size_of;
        let s = src_id as usize;
        let d = dst_id as usize;
        self.buffer_out[s].push((label_id, dst_id));
        self.buffer_in[d].push((label_id, src_id));
        self.buffer_out_collections[s].push(collection_id);
        self.buffer_in_collections[d].push(collection_id);
        let mut added = 2 * (size_of::<(u32, u32)>() + size_of::<u32>());
        if self.has_edge_ids {
            self.buffer_out_edge_ids[s].push(eid_id);
            self.buffer_in_edge_ids[d].push(eid_id);
            added += 2 * size_of::<u32>();
        }
        if self.has_weights {
            self.buffer_out_weights[s].push(weight);
            self.buffer_in_weights[d].push(weight);
            added += 2 * size_of::<f64>();
        }
        self.buffer_bytes += added;
    }

    /// Incrementally remove a simple edge (`edge_id = ""`) under the unscoped `""` collection.
    pub fn remove_edge(&mut self, src: &str, label: &str, dst: &str) {
        self.remove_edge_with_id_in_collection(src, label, dst, "", "");
    }

    /// Incrementally remove the `(src, label, dst, collection)` simple edge (`edge_id = ""`).
    pub fn remove_edge_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
    ) {
        self.remove_edge_with_id_in_collection(src, label, dst, "", collection);
    }

    /// Incrementally remove the specific `(src, label, dst, edge_id, collection)` edge.
    pub fn remove_edge_with_id_in_collection(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        collection: &str,
    ) {
        self.apply_remove_edge(src, label, dst, collection, edge_id);
        self.journal_record(
            || CsrWriteOp::RemoveEdge {
                src: src.to_string(),
                label: label.to_string(),
                dst: dst.to_string(),
                collection: collection.to_string(),
                edge_id: edge_id.to_string(),
            },
            OpOutcome::Applied,
        );
    }

    /// The edge removal itself, unjournaled.
    pub(crate) fn apply_remove_edge(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        collection: &str,
        edge_id: &str,
    ) {
        let (Some(&src_id), Some(&dst_id)) = (self.node_to_id.get(src), self.node_to_id.get(dst))
        else {
            return;
        };
        let Some(&label_id) = self.label_to_id.get(label) else {
            return;
        };
        let Some(&collection_id) = self.collection_to_id.get(collection) else {
            return;
        };
        let Some(eid_id) = self.edge_id_index(edge_id) else {
            return;
        };

        let removed_out = Self::swap_remove_from_buf(
            &mut self.buffer_out[src_id as usize],
            &mut self.buffer_out_collections[src_id as usize],
            self.has_weights
                .then_some(&mut self.buffer_out_weights[src_id as usize]),
            self.has_edge_ids
                .then_some(&mut self.buffer_out_edge_ids[src_id as usize]),
            label_id,
            dst_id,
            collection_id,
            eid_id,
        );
        let removed_in = Self::swap_remove_from_buf(
            &mut self.buffer_in[dst_id as usize],
            &mut self.buffer_in_collections[dst_id as usize],
            self.has_weights
                .then_some(&mut self.buffer_in_weights[dst_id as usize]),
            self.has_edge_ids
                .then_some(&mut self.buffer_in_edge_ids[dst_id as usize]),
            label_id,
            src_id,
            collection_id,
            eid_id,
        );
        self.buffer_bytes -= removed_out + removed_in;

        if self.dense_has_edge(src_id, label_id, dst_id, collection_id, eid_id) {
            self.deleted_edges
                .insert((src_id, label_id, dst_id, collection_id, eid_id));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn swap_remove_from_buf(
        buf: &mut Vec<(u32, u32)>,
        colls: &mut Vec<u32>,
        weights: Option<&mut Vec<f64>>,
        eids: Option<&mut Vec<u32>>,
        label_id: u32,
        other_id: u32,
        coll_id: u32,
        eid_id: u32,
    ) -> usize {
        use std::mem::size_of;
        let pos = buf.iter().enumerate().position(|(k, &(l, o))| {
            l == label_id
                && o == other_id
                && colls[k] == coll_id
                && eids.as_ref().is_none_or(|es| es[k] == eid_id)
        });
        let Some(pos) = pos else {
            return 0;
        };
        buf.swap_remove(pos);
        let mut removed = size_of::<(u32, u32)>();
        if pos < colls.len() {
            colls.swap_remove(pos);
            removed += size_of::<u32>();
        }
        if let Some(w) = weights
            && pos < w.len()
        {
            w.swap_remove(pos);
            removed += size_of::<f64>();
        }
        if let Some(es) = eids
            && pos < es.len()
        {
            es.swap_remove(pos);
            removed += size_of::<u32>();
        }
        removed
    }

    fn clear_node_out_buffer(&mut self, n: usize) {
        use std::mem::size_of;
        let mut cleared = self.buffer_out[n].len() * size_of::<(u32, u32)>()
            + self.buffer_out_collections[n].len() * size_of::<u32>();
        self.buffer_out[n].clear();
        self.buffer_out_collections[n].clear();
        if self.has_weights {
            cleared += self.buffer_out_weights[n].len() * size_of::<f64>();
            self.buffer_out_weights[n].clear();
        }
        if self.has_edge_ids {
            cleared += self.buffer_out_edge_ids[n].len() * size_of::<u32>();
            self.buffer_out_edge_ids[n].clear();
        }
        self.buffer_bytes -= cleared;
    }

    fn clear_node_in_buffer(&mut self, n: usize) {
        use std::mem::size_of;
        let mut cleared = self.buffer_in[n].len() * size_of::<(u32, u32)>()
            + self.buffer_in_collections[n].len() * size_of::<u32>();
        self.buffer_in[n].clear();
        self.buffer_in_collections[n].clear();
        if self.has_weights {
            cleared += self.buffer_in_weights[n].len() * size_of::<f64>();
            self.buffer_in_weights[n].clear();
        }
        if self.has_edge_ids {
            cleared += self.buffer_in_edge_ids[n].len() * size_of::<u32>();
            self.buffer_in_edge_ids[n].clear();
        }
        self.buffer_bytes -= cleared;
    }

    /// Remove ALL edges touching a node. Returns the number of edges removed.
    pub fn remove_node_edges(&mut self, node: &str) -> usize {
        let removed = self.apply_remove_node_edges(node);
        self.journal_record(
            || CsrWriteOp::RemoveNodeEdges {
                node: node.to_string(),
            },
            OpOutcome::Applied,
        );
        removed
    }

    /// The node-edge removal itself, unjournaled.
    pub(crate) fn apply_remove_node_edges(&mut self, node: &str) -> usize {
        let Some(&node_id) = self.node_to_id.get(node) else {
            return 0;
        };
        let mut removed = 0;

        let out_edges = self.dense_iter_out_coll_eid(node_id);
        for (label_id, dst_id, coll_id, eid_id) in &out_edges {
            let d = *dst_id as usize;
            let bytes = Self::swap_remove_from_buf(
                &mut self.buffer_in[d],
                &mut self.buffer_in_collections[d],
                self.has_weights.then_some(&mut self.buffer_in_weights[d]),
                self.has_edge_ids.then_some(&mut self.buffer_in_edge_ids[d]),
                *label_id,
                node_id,
                *coll_id,
                *eid_id,
            );
            self.buffer_bytes -= bytes;
            self.deleted_edges
                .insert((node_id, *label_id, *dst_id, *coll_id, *eid_id));
            removed += 1;
        }
        let n = node_id as usize;
        self.clear_node_out_buffer(n);

        let in_edges = self.dense_iter_in_coll_eid(node_id);
        for (label_id, src_id, coll_id, eid_id) in &in_edges {
            let s = *src_id as usize;
            let bytes = Self::swap_remove_from_buf(
                &mut self.buffer_out[s],
                &mut self.buffer_out_collections[s],
                self.has_weights.then_some(&mut self.buffer_out_weights[s]),
                self.has_edge_ids
                    .then_some(&mut self.buffer_out_edge_ids[s]),
                *label_id,
                node_id,
                *coll_id,
                *eid_id,
            );
            self.buffer_bytes -= bytes;
            self.deleted_edges
                .insert((*src_id, *label_id, node_id, *coll_id, *eid_id));
            removed += 1;
        }
        self.clear_node_in_buffer(n);

        removed
    }

    /// Remove all edges touching any node whose ID starts with `prefix`.
    ///
    /// Used for tenant purge: `prefix = "{tenant_id}:"` removes all
    /// edges belonging to that tenant.
    pub fn remove_nodes_with_prefix(&mut self, prefix: &str) {
        let matching_nodes: Vec<String> = self
            .node_to_id
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        for node in &matching_nodes {
            self.remove_node_edges(node);
        }
    }
}
