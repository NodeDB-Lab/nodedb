// SPDX-License-Identifier: Apache-2.0

//! Node / label string↔id interning and the node-label bitset.

use std::collections::hash_map::Entry;

use super::types::CsrIndex;
use crate::csr::rebuild::journal::{CsrWriteOp, OpOutcome};

impl CsrIndex {
    /// Get or create a dense ID for a node.
    ///
    /// Returns `Err(GraphError::NodeOverflow)` when the partition already holds
    /// `MAX_NODES_PER_CSR` nodes and a new name is introduced. The check uses a
    /// typed `Result` rather than `debug_assert!` so the failure mode is loud
    /// and deterministic — a silent `u32` wrap would reproduce the same class
    /// of bug as the label-overflow issue this crate fixed previously.
    pub(crate) fn ensure_node(&mut self, node: &str) -> Result<u32, crate::GraphError> {
        match self.node_to_id.entry(node.to_string()) {
            Entry::Occupied(e) => Ok(*e.get()),
            Entry::Vacant(e) => {
                let len = self.id_to_node.len();
                if len >= crate::MAX_NODES_PER_CSR {
                    return Err(crate::GraphError::NodeOverflow { used: len });
                }
                let id = len as u32;
                e.insert(id);
                self.id_to_node.push(node.to_string());
                self.record_interned_string(node);
                // Extend dense offsets (new node has 0 edges in dense part).
                self.out_offsets
                    .push(*self.out_offsets.last().unwrap_or(&0));
                self.in_offsets.push(*self.in_offsets.last().unwrap_or(&0));
                // Extend buffer and access tracking.
                self.buffer_out.push(Vec::new());
                self.buffer_in.push(Vec::new());
                self.buffer_out_weights.push(Vec::new());
                self.buffer_in_weights.push(Vec::new());
                self.buffer_out_edge_ids.push(Vec::new());
                self.buffer_in_edge_ids.push(Vec::new());
                self.buffer_out_collections.push(Vec::new());
                self.buffer_in_collections.push(Vec::new());
                self.node_label_bits.push(0);
                self.access_counts
                    .push(std::sync::atomic::AtomicU32::new(0));
                Ok(id)
            }
        }
    }

    /// Get or create a dense ID for a label.
    ///
    /// Returns `Err(GraphError::LabelOverflow)` if the id space is
    /// exhausted (`MAX_EDGE_LABELS` distinct labels already interned).
    /// The DSL ingress layer enforces a far tighter user-facing cap,
    /// so this branch is effectively unreachable in practice — but the
    /// Result is propagated so the ceiling failure mode is typed and
    /// loud rather than a silent cast.
    pub(crate) fn ensure_label(&mut self, label: &str) -> Result<u32, crate::GraphError> {
        match self.label_to_id.entry(label.to_string()) {
            Entry::Occupied(e) => Ok(*e.get()),
            Entry::Vacant(e) => {
                let len = self.id_to_label.len();
                if len >= crate::MAX_EDGE_LABELS {
                    return Err(crate::GraphError::LabelOverflow { used: len });
                }
                let id = len as u32;
                e.insert(id);
                self.id_to_label.push(label.to_string());
                self.record_interned_string(label);
                Ok(id)
            }
        }
    }

    /// Get or create a dense id for a collection name.
    ///
    /// Unlike labels/nodes there is no hard cap: the number of distinct
    /// collections in a partition is bounded by DDL and far below any `u32`
    /// concern. `""` (the unscoped sentinel) interns like any other name.
    pub(crate) fn ensure_collection(&mut self, collection: &str) -> u32 {
        match self.collection_to_id.entry(collection.to_string()) {
            Entry::Occupied(e) => *e.get(),
            Entry::Vacant(e) => {
                let id = self.id_to_collection.len() as u32;
                e.insert(id);
                self.id_to_collection.push(collection.to_string());
                self.record_interned_string(collection);
                id
            }
        }
    }

    /// Look up the dense collection id for a collection name, if interned.
    ///
    /// Returns `None` when no edge in this partition was inserted under
    /// `collection` — the collection-scoped read paths (MATCH `IN '<c>'`,
    /// RAG) treat that as "no edges in this collection" (empty result).
    pub fn collection_id(&self, collection: &str) -> Option<u32> {
        self.collection_to_id.get(collection).copied()
    }

    /// Collection name for a dense collection id.
    pub fn collection_name(&self, collection_id: u32) -> Option<&str> {
        self.id_to_collection
            .get(collection_id as usize)
            .map(String::as_str)
    }

    /// Enable parallel edge-ID arrays and backfill existing dense/buffer slots with `0` (`""`).
    pub(crate) fn enable_edge_ids(&mut self) {
        self.has_edge_ids = true;
        if !self.out_targets.is_empty() {
            self.out_edge_ids = Some(vec![0u32; self.out_targets.len()].into());
        }
        if !self.in_targets.is_empty() {
            self.in_edge_ids = Some(vec![0u32; self.in_targets.len()].into());
        }
        let mut added_elems = 0usize;
        for (buf, ebuf) in self
            .buffer_out
            .iter()
            .zip(self.buffer_out_edge_ids.iter_mut())
        {
            if ebuf.len() < buf.len() {
                added_elems += buf.len() - ebuf.len();
                ebuf.resize(buf.len(), 0);
            }
        }
        for (buf, ebuf) in self
            .buffer_in
            .iter()
            .zip(self.buffer_in_edge_ids.iter_mut())
        {
            if ebuf.len() < buf.len() {
                added_elems += buf.len() - ebuf.len();
                ebuf.resize(buf.len(), 0);
            }
        }
        self.buffer_bytes += added_elems * std::mem::size_of::<u32>();
    }

    /// Intern `edge_id` into `id_to_edge_id`. `""` always resolves to `0`.
    pub(crate) fn ensure_edge_id(&mut self, edge_id: &str) -> u32 {
        if edge_id.is_empty() {
            return 0;
        }
        if let Some(&id) = self.edge_id_to_id.get(edge_id) {
            return id;
        }
        let id = self.id_to_edge_id.len() as u32;
        self.edge_id_to_id.insert(edge_id.to_string(), id);
        self.id_to_edge_id.push(edge_id.to_string());
        self.record_interned_string(edge_id);
        id
    }

    /// Look up the interned edge-id index, `Some(0)` for `""`, `None` if never interned.
    pub fn edge_id_index(&self, edge_id: &str) -> Option<u32> {
        if edge_id.is_empty() {
            Some(0)
        } else if !self.has_edge_ids {
            None
        } else {
            self.edge_id_to_id.get(edge_id).copied()
        }
    }

    /// Edge identifier string for an interned edge-id index (`""` for index `0`).
    pub fn edge_id_name(&self, edge_id_idx: u32) -> &str {
        self.id_to_edge_id
            .get(edge_id_idx as usize)
            .map_or("", String::as_str)
    }

    // ── Surrogate methods ──

    /// Set the surrogate for `(collection, node)`, identified by user-visible
    /// names.
    ///
    /// Call once per node after `add_edge_in_collection` / `put_edge_in_collection`
    /// has allocated a CSR-local id for it. If the node is not yet interned
    /// this is a no-op and does not intern `collection`. Calling with
    /// `Surrogate::ZERO` is a no-op.
    pub fn set_node_surrogate(
        &mut self,
        collection: &str,
        node: &str,
        surrogate: nodedb_types::Surrogate,
    ) {
        let raw = surrogate.as_u32();
        self.apply_set_node_surrogate(collection, node, raw);
        self.journal_record(
            || CsrWriteOp::SetNodeSurrogate {
                collection: collection.to_string(),
                node: node.to_string(),
                surrogate: raw,
            },
            OpOutcome::Applied,
        );
    }

    /// The surrogate bind itself, unjournaled. `raw == 0` is a no-op.
    pub(crate) fn apply_set_node_surrogate(&mut self, collection: &str, node: &str, raw: u32) {
        if raw == 0 {
            return;
        }
        let Some(&local_id) = self.node_to_id.get(node) else {
            return;
        };
        let cid = self.ensure_collection(collection);
        if let Some(old) = self.collection_surrogates.insert((cid, local_id), raw)
            && old != raw
            && self.surrogate_to_local.get(&old) == Some(&(cid, local_id))
        {
            self.surrogate_to_local.remove(&old);
        }
        self.surrogate_to_local.insert(raw, (cid, local_id));
    }

    /// Forward lookup: the `Surrogate` bound to `(collection, node)`, or `None`
    /// if the node or collection is unknown to this partition or has no
    /// surrogate set.
    pub fn node_surrogate(&self, collection: &str, node: &str) -> Option<nodedb_types::Surrogate> {
        let &local_id = self.node_to_id.get(node)?;
        let raw = self.node_surrogate_raw(collection, local_id);
        if raw == 0 {
            None
        } else {
            Some(nodedb_types::Surrogate::new(raw))
        }
    }

    /// Return the raw surrogate `u32` for `(collection, local_id)`.
    ///
    /// Returns `0` (the ZERO sentinel) when the collection or binding is absent.
    pub fn node_surrogate_raw(&self, collection: &str, local_id: u32) -> u32 {
        let Some(cid) = self.collection_id(collection) else {
            return 0;
        };
        self.node_surrogate_raw_in(cid, local_id)
    }

    /// Return the raw surrogate `u32` for `(collection_id, local_id)`.
    ///
    /// Returns `0` (the ZERO sentinel) when no binding exists for that pair.
    pub fn node_surrogate_raw_in(&self, collection_id: u32, local_id: u32) -> u32 {
        self.collection_surrogates
            .get(&(collection_id, local_id))
            .copied()
            .unwrap_or(0)
    }

    /// Resolve a node name to its CSR-local id.
    ///
    /// The name table is rebuilt from durable storage on every open, so this
    /// resolution always works.
    pub fn local_id_for_node(&self, node: &str) -> Option<u32> {
        self.node_to_id.get(node).copied()
    }

    /// Resolve a `Surrogate` in `collection` to its CSR-local node id without
    /// touching the node-name table.
    ///
    /// Returns `None` for `Surrogate::ZERO`, for unknown collections, and for
    /// surrogates bound to another collection or unbound in this partition.
    pub fn local_id_for_surrogate(
        &self,
        collection: &str,
        surrogate: nodedb_types::Surrogate,
    ) -> Option<u32> {
        let raw = surrogate.as_u32();
        if raw == 0 {
            return None;
        }
        let cid = self.collection_id(collection)?;
        let &(bound_cid, local_id) = self.surrogate_to_local.get(&raw)?;
        (bound_cid == cid).then_some(local_id)
    }

    /// Look up the user-visible node name bound to `surrogate` in `collection`.
    ///
    /// Returns `None` for `Surrogate::ZERO`, for unknown collections, and for
    /// surrogates bound to another collection or unbound in this partition.
    pub fn node_id_for_surrogate(
        &self,
        collection: &str,
        surrogate: nodedb_types::Surrogate,
    ) -> Option<&str> {
        let local_id = self.local_id_for_surrogate(collection, surrogate)?;
        self.id_to_node.get(local_id as usize).map(String::as_str)
    }

    /// Whether `local_id` carries a non-zero surrogate present in `bm`.
    ///
    /// When `collection_id` is `Some(cid)`, checks only `(cid, local_id)`.
    /// When `None`, checks every interned collection in this partition and
    /// returns `true` if any bound non-zero surrogate for `local_id` is in `bm`.
    pub fn node_matches_surrogate_bitmap(
        &self,
        collection_id: Option<u32>,
        local_id: u32,
        bm: &nodedb_types::SurrogateBitmap,
    ) -> bool {
        match collection_id {
            Some(cid) => {
                let raw = self.node_surrogate_raw_in(cid, local_id);
                raw != 0 && bm.contains(nodedb_types::Surrogate::new(raw))
            }
            None => (0..self.id_to_collection.len() as u32).any(|cid| {
                let raw = self.node_surrogate_raw_in(cid, local_id);
                raw != 0 && bm.contains(nodedb_types::Surrogate::new(raw))
            }),
        }
    }

    /// Remove all surrogate bindings belonging to `collection`.
    pub fn clear_collection_surrogates(&mut self, collection: &str) {
        self.apply_clear_collection_surrogates(collection);
        self.journal_record(
            || CsrWriteOp::ClearCollectionSurrogates {
                collection: collection.to_string(),
            },
            OpOutcome::Applied,
        );
    }

    /// Unjournaled removal of all surrogate bindings for `collection`.
    pub(crate) fn apply_clear_collection_surrogates(&mut self, collection: &str) {
        let Some(cid) = self.collection_id(collection) else {
            return;
        };
        let mut removed_raws = Vec::new();
        self.collection_surrogates.retain(|&(c, _), &mut raw| {
            if c == cid {
                removed_raws.push(raw);
                false
            } else {
                true
            }
        });
        for raw in removed_raws {
            if self
                .surrogate_to_local
                .get(&raw)
                .is_some_and(|&(c, _)| c == cid)
            {
                self.surrogate_to_local.remove(&raw);
            }
        }
    }

    // ── Node label methods ──

    /// Get or create a node label ID (max 64 labels).
    fn ensure_node_label(&mut self, label: &str) -> Option<u8> {
        if let Some(&id) = self.node_label_to_id.get(label) {
            return Some(id);
        }
        let id = self.node_label_names.len();
        if id >= 64 {
            return None; // bitset limit
        }
        let id = id as u8;
        self.node_label_to_id.insert(label.to_string(), id);
        self.node_label_names.push(label.to_string());
        self.record_interned_string(label);
        Some(id)
    }

    /// Add a label to a node.
    ///
    /// Returns `Ok(false)` if the 64 distinct node-label limit is hit (the
    /// label is silently ignored). Returns `Err(GraphError::NodeOverflow)` if
    /// the node is new and the partition's node-id space is exhausted.
    pub fn add_node_label(&mut self, node: &str, label: &str) -> Result<bool, crate::GraphError> {
        let result = self.apply_add_node_label(node, label);
        self.journal_record(
            || CsrWriteOp::AddNodeLabel {
                node: node.to_string(),
                label: label.to_string(),
            },
            OpOutcome::of_label(&result),
        );
        result
    }

    /// The label add itself, unjournaled.
    pub(crate) fn apply_add_node_label(
        &mut self,
        node: &str,
        label: &str,
    ) -> Result<bool, crate::GraphError> {
        let node_id = self.ensure_node(node)?;
        let Some(label_id) = self.ensure_node_label(label) else {
            return Ok(false);
        };
        self.node_label_bits[node_id as usize] |= 1u64 << label_id;
        Ok(true)
    }

    /// Remove a label from a node.
    pub fn remove_node_label(&mut self, node: &str, label: &str) {
        self.apply_remove_node_label(node, label);
        self.journal_record(
            || CsrWriteOp::RemoveNodeLabel {
                node: node.to_string(),
                label: label.to_string(),
            },
            OpOutcome::Applied,
        );
    }

    /// The label removal itself, unjournaled.
    pub(crate) fn apply_remove_node_label(&mut self, node: &str, label: &str) {
        let Some(&node_id) = self.node_to_id.get(node) else {
            return;
        };
        let Some(&label_id) = self.node_label_to_id.get(label) else {
            return;
        };
        self.node_label_bits[node_id as usize] &= !(1u64 << label_id);
    }

    /// Check if a node has a specific label.
    pub fn node_has_label(&self, node_id: u32, label: &str) -> bool {
        let Some(&label_id) = self.node_label_to_id.get(label) else {
            return false;
        };
        let bits = self
            .node_label_bits
            .get(node_id as usize)
            .copied()
            .unwrap_or(0);
        bits & (1u64 << label_id) != 0
    }

    /// Every node carrying at least one label, as `(node_name, label_names)`.
    ///
    /// Node NAMES, not local ids: the local id of a node is assigned by
    /// whatever order the CSR was built in (the `EdgeStore` scan on a rebuild,
    /// or `ensure_node` vivification order on a replay), so it is not stable
    /// across restarts. Any consumer that persists this state and installs it
    /// back through `add_node_label` therefore reattaches each label to the
    /// node it actually belonged to, instead of to whichever node happens to
    /// hold that id in the next process.
    ///
    /// Unlabeled nodes are skipped — their bitset is zero and carries no
    /// information.
    pub fn labeled_nodes(&self) -> Vec<(&str, Vec<&str>)> {
        let mut out = Vec::new();
        for (local_id, &bits) in self.node_label_bits.iter().enumerate() {
            if bits == 0 {
                continue;
            }
            let Some(name) = self.id_to_node.get(local_id) else {
                continue;
            };
            let labels = self.node_labels(local_id as u32);
            if labels.is_empty() {
                continue;
            }
            out.push((name.as_str(), labels));
        }
        out
    }

    /// Get all label names for a node.
    pub fn node_labels(&self, node_id: u32) -> Vec<&str> {
        let bits = self
            .node_label_bits
            .get(node_id as usize)
            .copied()
            .unwrap_or(0);
        if bits == 0 {
            return Vec::new();
        }
        let mut labels = Vec::new();
        for (i, name) in self.node_label_names.iter().enumerate() {
            if bits & (1u64 << i) != 0 {
                labels.push(name.as_str());
            }
        }
        labels
    }
}
