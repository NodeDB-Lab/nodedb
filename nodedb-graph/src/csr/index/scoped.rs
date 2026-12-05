// SPDX-License-Identifier: Apache-2.0

//! Collection-scoped read paths.
//!
//! A CSR partition holds every collection's edges under one shared node space
//! (nodes, node-labels and surrogates are shared across collections; only edges
//! carry a collection id). These methods filter traversal to a single
//! collection so a `MATCH ... IN '<collection>'` / GraphRAG read never crosses
//! a collection boundary.

use super::types::{CsrIndex, Direction};

impl CsrIndex {
    /// Collection-scoped neighbor lookup returning `(label, neighbor, edge_id)`.
    pub fn neighbors_in_collection_with_ids(
        &self,
        node: &str,
        label_filter: &[&str],
        direction: Direction,
        collection: &str,
    ) -> Vec<(String, String, String)> {
        self.neighbor_rows_with_weights(node, label_filter, direction, Some(collection), false)
            .into_iter()
            .map(|(l, n, eid, _)| (l, n, eid))
            .collect()
    }

    /// Unscoped neighbor lookup returning `(label, neighbor, edge_id)`.
    pub fn neighbors_with_ids(
        &self,
        node: &str,
        label_filter: &[&str],
        direction: Direction,
    ) -> Vec<(String, String, String)> {
        self.neighbor_rows_with_weights(node, label_filter, direction, None, false)
            .into_iter()
            .map(|(l, n, eid, _)| (l, n, eid))
            .collect()
    }

    /// Neighbor lookup returning `(label, neighbor, edge_id, weight)` for
    /// `NeighborsMulti` and cluster hop expansion.
    ///
    /// When `collection` is `Some`, filters edges to that collection; when
    /// `None`, spans every collection in this partition. When `with_weights` is
    /// `false` or this index has no weighted edges, weight is `1.0`.
    pub fn neighbor_rows_with_weights(
        &self,
        node: &str,
        label_filter: &[&str],
        direction: Direction,
        collection: Option<&str>,
        with_weights: bool,
    ) -> Vec<(String, String, String, f64)> {
        let Some(&node_id) = self.node_to_id.get(node) else {
            return Vec::new();
        };
        let collection_id = match collection {
            Some(c) => match self.collection_id(c) {
                Some(cid) => Some(cid),
                None => return Vec::new(),
            },
            None => None,
        };
        self.record_access(node_id);
        let labels = self.label_filter(label_filter);
        let read_weights = with_weights && self.has_weights;
        let mut result = Vec::new();

        if matches!(direction, Direction::Out | Direction::Both) {
            match collection_id {
                Some(cid) => {
                    for (lid, dst, eid) in self.dense_scoped_eid(node_id, cid, true) {
                        if labels.keeps(lid) {
                            let w = if read_weights {
                                self.edge_weight_by_ids(node_id, lid, dst, cid, eid, true)
                            } else {
                                1.0
                            };
                            result.push((
                                self.id_to_label[lid as usize].clone(),
                                self.id_to_node[dst as usize].clone(),
                                self.edge_id_name(eid).to_string(),
                                w,
                            ));
                        }
                    }
                }
                None => {
                    for (lid, dst, cid, eid) in self.dense_iter_out_coll_eid(node_id) {
                        if labels.keeps(lid) {
                            let w = if read_weights {
                                self.edge_weight_by_ids(node_id, lid, dst, cid, eid, true)
                            } else {
                                1.0
                            };
                            result.push((
                                self.id_to_label[lid as usize].clone(),
                                self.id_to_node[dst as usize].clone(),
                                self.edge_id_name(eid).to_string(),
                                w,
                            ));
                        }
                    }
                }
            }
        }
        if matches!(direction, Direction::In | Direction::Both) {
            match collection_id {
                Some(cid) => {
                    for (lid, src, eid) in self.dense_scoped_eid(node_id, cid, false) {
                        if labels.keeps(lid) && direction.in_pass_keeps(&src, &node_id) {
                            let w = if read_weights {
                                self.edge_weight_by_ids(src, lid, node_id, cid, eid, false)
                            } else {
                                1.0
                            };
                            result.push((
                                self.id_to_label[lid as usize].clone(),
                                self.id_to_node[src as usize].clone(),
                                self.edge_id_name(eid).to_string(),
                                w,
                            ));
                        }
                    }
                }
                None => {
                    for (lid, src, cid, eid) in self.dense_iter_in_coll_eid(node_id) {
                        if labels.keeps(lid) && direction.in_pass_keeps(&src, &node_id) {
                            let w = if read_weights {
                                self.edge_weight_by_ids(src, lid, node_id, cid, eid, false)
                            } else {
                                1.0
                            };
                            result.push((
                                self.id_to_label[lid as usize].clone(),
                                self.id_to_node[src as usize].clone(),
                                self.edge_id_name(eid).to_string(),
                                w,
                            ));
                        }
                    }
                }
            }
        }
        result
    }

    /// Collection-scoped neighbor lookup by string name.
    ///
    /// Like [`Self::neighbors`], with the same `label_filter` set semantics,
    /// but only traverses edges tagged with
    /// `collection`. A collection with no edges in this partition yields an
    /// empty result (never falls back to the merged, cross-collection view).
    /// Used by collection-scoped GraphRAG BFS so expansion never crosses a
    /// collection boundary.
    pub fn neighbors_in_collection(
        &self,
        node: &str,
        label_filter: &[&str],
        direction: Direction,
        collection: &str,
    ) -> Vec<(String, String)> {
        let Some(&node_id) = self.node_to_id.get(node) else {
            return Vec::new();
        };
        let Some(collection_id) = self.collection_id(collection) else {
            return Vec::new();
        };
        self.record_access(node_id);
        let labels = self.label_filter(label_filter);
        let keep = |lid: u32| labels.keeps(lid);

        let mut result = Vec::new();
        if matches!(direction, Direction::Out | Direction::Both) {
            for (lid, dst) in self.iter_out_edges_raw_in(node_id, collection_id) {
                if keep(lid) {
                    result.push((
                        self.id_to_label[lid as usize].clone(),
                        self.id_to_node[dst as usize].clone(),
                    ));
                }
            }
        }
        if matches!(direction, Direction::In | Direction::Both) {
            for (lid, src) in self.iter_in_edges_raw_in(node_id, collection_id) {
                if keep(lid) && direction.in_pass_keeps(&src, &node_id) {
                    result.push((
                        self.id_to_label[lid as usize].clone(),
                        self.id_to_node[src as usize].clone(),
                    ));
                }
            }
        }
        result
    }

    /// Collection-scoped raw outbound iteration: yields `(label_id, dst)` for
    /// edges inserted under `collection_id` only (dense + buffer, minus
    /// deleted). Used by the MATCH / RAG collection-scoped read paths so a
    /// `... IN '<collection>'` query never traverses another collection's
    /// edges even though all collections share one CSR partition.
    pub fn iter_out_edges_raw_in(
        &self,
        node: u32,
        collection_id: u32,
    ) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.dense_scoped_eid(node, collection_id, true)
            .into_iter()
            .map(|(lid, other, _)| (lid, other))
    }

    /// Collection-scoped raw inbound iteration (see `iter_out_edges_raw_in`).
    pub fn iter_in_edges_raw_in(
        &self,
        node: u32,
        collection_id: u32,
    ) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.dense_scoped_eid(node, collection_id, false)
            .into_iter()
            .map(|(lid, other, _)| (lid, other))
    }

    /// Collection-scoped raw outbound iteration with edge ID: yields `(label_id, dst, edge_id_idx)`.
    pub fn iter_out_edges_raw_in_with_id(
        &self,
        node: u32,
        collection_id: u32,
    ) -> impl Iterator<Item = (u32, u32, u32)> + '_ {
        self.dense_scoped_eid(node, collection_id, true).into_iter()
    }

    /// Collection-scoped raw inbound iteration with edge ID: yields `(label_id, src, edge_id_idx)`.
    pub fn iter_in_edges_raw_in_with_id(
        &self,
        node: u32,
        collection_id: u32,
    ) -> impl Iterator<Item = (u32, u32, u32)> + '_ {
        self.dense_scoped_eid(node, collection_id, false)
            .into_iter()
    }

    /// Raw outbound iteration with each edge's collection: yields
    /// `(label_id, dst, collection_id)` for every live edge (dense + buffer,
    /// minus deleted). [`Self::collection_name`] names the collection, so a
    /// reader of one crossed edge finds its storage key without a collection
    /// scope.
    pub fn iter_out_edges_raw_with_collection(&self, node: u32) -> Vec<(u32, u32, u32)> {
        self.dense_iter_out_coll_eid(node)
            .into_iter()
            .map(|(l, d, c, _)| (l, d, c))
            .collect()
    }

    /// Raw inbound iteration with each edge's collection: yields
    /// `(label_id, src, collection_id)` (see
    /// [`Self::iter_out_edges_raw_with_collection`]).
    pub fn iter_in_edges_raw_with_collection(&self, node: u32) -> Vec<(u32, u32, u32)> {
        self.dense_iter_in_coll_eid(node)
            .into_iter()
            .map(|(l, s, c, _)| (l, s, c))
            .collect()
    }

    /// Raw outbound iteration yielding `(label_id, dst, collection_id, edge_id_idx)`.
    pub fn iter_out_edges_raw_with_collection_and_id(
        &self,
        node: u32,
    ) -> Vec<(u32, u32, u32, u32)> {
        self.dense_iter_out_coll_eid(node)
    }

    /// Raw inbound iteration yielding `(label_id, src, collection_id, edge_id_idx)`.
    pub fn iter_in_edges_raw_with_collection_and_id(&self, node: u32) -> Vec<(u32, u32, u32, u32)> {
        self.dense_iter_in_coll_eid(node)
    }

    /// Build the collection-filtered `(label, neighbor, edge_id_idx)` list for a node.
    /// `outbound = true` selects out-edges, `false` selects in-edges.
    fn dense_scoped_eid(
        &self,
        node: u32,
        collection_id: u32,
        outbound: bool,
    ) -> Vec<(u32, u32, u32)> {
        let idx = node as usize;
        let (offsets, targets, labels, collections, edge_ids) = if outbound {
            (
                &self.out_offsets,
                &self.out_targets,
                &self.out_labels,
                &self.out_collections,
                &self.out_edge_ids,
            )
        } else {
            (
                &self.in_offsets,
                &self.in_targets,
                &self.in_labels,
                &self.in_collections,
                &self.in_edge_ids,
            )
        };
        let mut result = Vec::new();
        if idx + 1 < offsets.len() {
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            for i in start..end {
                if collections.get(i).copied().unwrap_or(0) != collection_id {
                    continue;
                }
                let lid = labels[i];
                let other = targets[i];
                let eid = edge_ids
                    .as_ref()
                    .and_then(|e| e.get(i).copied())
                    .unwrap_or(0);
                let deleted = if outbound {
                    self.deleted_edges
                        .contains(&(node, lid, other, collection_id, eid))
                } else {
                    self.deleted_edges
                        .contains(&(other, lid, node, collection_id, eid))
                };
                if !deleted {
                    result.push((lid, other, eid));
                }
            }
        }
        // Buffer edges for this node, filtered by collection.
        let (buf, buf_coll, buf_eids) = if outbound {
            (
                self.buffer_out.get(idx),
                self.buffer_out_collections.get(idx),
                self.buffer_out_edge_ids.get(idx),
            )
        } else {
            (
                self.buffer_in.get(idx),
                self.buffer_in_collections.get(idx),
                self.buffer_in_edge_ids.get(idx),
            )
        };
        if let (Some(buf), Some(buf_coll)) = (buf, buf_coll) {
            for (k, &(lid, other)) in buf.iter().enumerate() {
                if buf_coll.get(k).copied().unwrap_or(0) == collection_id {
                    let eid = if self.has_edge_ids {
                        buf_eids.and_then(|e| e.get(k)).copied().unwrap_or(0)
                    } else {
                        0
                    };
                    result.push((lid, other, eid));
                }
            }
        }
        result
    }
}
