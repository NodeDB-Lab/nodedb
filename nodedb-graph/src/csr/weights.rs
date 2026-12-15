// SPDX-License-Identifier: Apache-2.0

//! Edge weight management for the CSR index.
//!
//! Optional `f64` weight per edge stored in parallel arrays. `None` when the
//! graph is entirely unweighted (zero memory overhead). Populated from the
//! `"weight"` edge property at insertion time. Unweighted edges default to 1.0.

use super::index::CsrIndex;
use crate::csr::LocalNodeId;

impl CsrIndex {
    /// Enable weight tracking. Backfills existing buffer entries with 1.0.
    pub(crate) fn enable_weights(&mut self) {
        self.has_weights = true;

        // Backfill existing dense arrays with 1.0.
        if !self.out_targets.is_empty() {
            self.out_weights = Some(vec![1.0; self.out_targets.len()].into());
        }
        if !self.in_targets.is_empty() {
            self.in_weights = Some(vec![1.0; self.in_targets.len()].into());
        }

        // Backfill existing buffer entries with 1.0.
        let mut added_elems = 0usize;
        for (buf, wbuf) in self
            .buffer_out
            .iter()
            .zip(self.buffer_out_weights.iter_mut())
        {
            if wbuf.len() < buf.len() {
                added_elems += buf.len() - wbuf.len();
                wbuf.resize(buf.len(), 1.0);
            }
        }
        for (buf, wbuf) in self.buffer_in.iter().zip(self.buffer_in_weights.iter_mut()) {
            if wbuf.len() < buf.len() {
                added_elems += buf.len() - wbuf.len();
                wbuf.resize(buf.len(), 1.0);
            }
        }
        self.buffer_bytes += added_elems * std::mem::size_of::<f64>();
    }

    /// Whether this CSR has any weighted edges.
    pub fn has_weights(&self) -> bool {
        self.has_weights
    }

    /// Get the weight of the i-th outbound edge from a node (dense CSR only).
    ///
    /// `edge_idx` is the absolute index into `out_targets`/`out_weights`.
    /// Returns 1.0 for unweighted graphs.
    pub fn out_edge_weight(&self, edge_idx: usize) -> f64 {
        self.out_weights
            .as_ref()
            .and_then(|ws| ws.get(edge_idx).copied())
            .unwrap_or(1.0)
    }

    /// Get the weight of the i-th inbound edge to a node (dense CSR only).
    pub fn in_edge_weight(&self, edge_idx: usize) -> f64 {
        self.in_weights
            .as_ref()
            .and_then(|ws| ws.get(edge_idx).copied())
            .unwrap_or(1.0)
    }

    /// Get the weight of an edge between `src` and `dst` via `label`.
    ///
    /// Returns the minimum live weight when multiple parallel edges share `(src, label, dst)`,
    /// `1.0` if unweighted, or `None` if no matching live edge exists.
    pub fn edge_weight(&self, src: &str, label: &str, dst: &str) -> Option<f64> {
        let src_id = *self.node_to_id.get(src)?;
        let dst_id = *self.node_to_id.get(dst)?;
        let label_id = *self.label_to_id.get(label)?;

        let mut best: Option<f64> = None;

        // Check dense CSR.
        let idx = src_id as usize;
        if idx + 1 < self.out_offsets.len() {
            let start = self.out_offsets[idx] as usize;
            let end = self.out_offsets[idx + 1] as usize;
            for i in start..end {
                let coll = self.out_collections.get(i).copied().unwrap_or(0);
                let eid = self.dense_out_edge_id(i);
                if self.out_labels[i] == label_id
                    && self.out_targets[i] == dst_id
                    && !self
                        .deleted_edges
                        .contains(&(src_id, label_id, dst_id, coll, eid))
                {
                    let w = self.out_edge_weight(i);
                    best = Some(best.map_or(w, |cur| cur.min(w)));
                }
            }
        }

        // Check buffer.
        if idx < self.buffer_out.len() {
            for (buf_idx, &(l, d)) in self.buffer_out[idx].iter().enumerate() {
                if l == label_id && d == dst_id {
                    let w = if self.has_weights {
                        self.buffer_out_weights[idx]
                            .get(buf_idx)
                            .copied()
                            .unwrap_or(1.0)
                    } else {
                        1.0
                    };
                    best = Some(best.map_or(w, |cur| cur.min(w)));
                }
            }
        }

        best
    }

    /// Look up the live weight of a specific `(src, label, dst, coll, edge_id)` edge by dense ids.
    pub fn edge_weight_by_ids(
        &self,
        src_id: u32,
        label_id: u32,
        dst_id: u32,
        coll_id: u32,
        eid_id: u32,
        outbound: bool,
    ) -> f64 {
        if !self.has_weights {
            return 1.0;
        }
        let (
            node_id,
            other_id,
            offsets,
            labels,
            targets,
            colls,
            weights,
            edge_ids,
            buf,
            buf_c,
            buf_w,
            buf_e,
        ) = if outbound {
            (
                src_id,
                dst_id,
                &self.out_offsets,
                &self.out_labels,
                &self.out_targets,
                &self.out_collections,
                &self.out_weights,
                &self.out_edge_ids,
                &self.buffer_out,
                &self.buffer_out_collections,
                &self.buffer_out_weights,
                &self.buffer_out_edge_ids,
            )
        } else {
            (
                dst_id,
                src_id,
                &self.in_offsets,
                &self.in_labels,
                &self.in_targets,
                &self.in_collections,
                &self.in_weights,
                &self.in_edge_ids,
                &self.buffer_in,
                &self.buffer_in_collections,
                &self.buffer_in_weights,
                &self.buffer_in_edge_ids,
            )
        };
        let idx = node_id as usize;
        if let (Some(edges), Some(c)) = (buf.get(idx), buf_c.get(idx)) {
            let eids = buf_e.get(idx);
            if let Some(k) = edges.iter().enumerate().position(|(k, &(l, o))| {
                l == label_id
                    && o == other_id
                    && c.get(k).copied().unwrap_or(0) == coll_id
                    && (!self.has_edge_ids
                        || eids.and_then(|e| e.get(k)).copied().unwrap_or(0) == eid_id)
            }) {
                return buf_w
                    .get(idx)
                    .and_then(|w| w.get(k))
                    .copied()
                    .unwrap_or(1.0);
            }
        }
        if idx + 1 < offsets.len() {
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            for i in start..end {
                let c = colls.get(i).copied().unwrap_or(0);
                let e = edge_ids
                    .as_ref()
                    .and_then(|es| es.get(i).copied())
                    .unwrap_or(0);
                if labels[i] == label_id && targets[i] == other_id && c == coll_id && e == eid_id {
                    return weights
                        .as_ref()
                        .and_then(|w| w.get(i).copied())
                        .unwrap_or(1.0);
                }
            }
        }
        1.0
    }

    /// Iterate outbound edges of a node with weights: `(label_id, dst_id, weight)`.
    ///
    /// Yields from both dense CSR and buffer, excluding deleted edges.
    /// Weights are 1.0 for unweighted graphs.
    pub fn iter_out_edges_weighted(
        &self,
        node: LocalNodeId,
    ) -> impl Iterator<Item = (u32, LocalNodeId, f64)> + '_ {
        let node = node.raw(self.partition_tag);
        let tag = self.partition_tag;
        let idx = node as usize;

        // Dense edges with weights.
        let dense_start = if idx + 1 < self.out_offsets.len() {
            self.out_offsets[idx] as usize
        } else {
            0
        };
        let dense_end = if idx + 1 < self.out_offsets.len() {
            self.out_offsets[idx + 1] as usize
        } else {
            0
        };

        let dense = (dense_start..dense_end)
            .filter_map(move |i| {
                let lid = self.out_labels[i];
                let dst = self.out_targets[i];
                let coll = self.out_collections.get(i).copied().unwrap_or(0);
                let eid = self.dense_out_edge_id(i);
                if self.deleted_edges.contains(&(node, lid, dst, coll, eid)) {
                    None
                } else {
                    Some((lid, dst, self.out_edge_weight(i)))
                }
            })
            .collect::<Vec<_>>();

        // Buffer edges with weights.
        let buffer = if idx < self.buffer_out.len() {
            self.buffer_out[idx]
                .iter()
                .enumerate()
                .map(|(buf_idx, &(lid, dst))| {
                    let w = if self.has_weights {
                        self.buffer_out_weights[idx]
                            .get(buf_idx)
                            .copied()
                            .unwrap_or(1.0)
                    } else {
                        1.0
                    };
                    (lid, dst, w)
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        dense
            .into_iter()
            .chain(buffer)
            .map(move |(lid, dst, w)| (lid, LocalNodeId::new(dst, tag), w))
    }

    /// Raw u32 variant of `iter_out_edges_weighted`. In-partition
    /// algorithm use only — see [`Self::iter_out_edges_raw`] for the
    /// safety rationale.
    pub fn iter_out_edges_weighted_raw(
        &self,
        node: u32,
    ) -> impl Iterator<Item = (u32, u32, f64)> + '_ {
        self.iter_out_edges_weighted(self.local(node))
            .map(move |(lid, dst, w)| (lid, dst.raw(self.partition_tag), w))
    }

    /// Iterate live outbound edges of `node` as `(label_id, dst_id, edge_id_idx, weight)`.
    pub(crate) fn dense_iter_out_weighted_with_id(
        &self,
        node: u32,
    ) -> impl Iterator<Item = (u32, u32, u32, f64)> + '_ {
        let idx = node as usize;
        let dense_range = self
            .out_offsets
            .get(idx..)
            .and_then(|o| o.first().zip(o.get(1)))
            .map_or(0..0, |(&s, &e)| s as usize..e as usize);
        let dense = dense_range.filter_map(move |i| {
            let lid = self.out_labels[i];
            let dst = self.out_targets[i];
            let coll = self.out_collections.get(i).copied().unwrap_or(0);
            let eid = self.dense_out_edge_id(i);
            if self.deleted_edges.contains(&(node, lid, dst, coll, eid)) {
                None
            } else {
                Some((lid, dst, eid, self.out_edge_weight(i)))
            }
        });
        let buffer = self
            .buffer_out
            .get(idx)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .enumerate()
            .map(move |(k, &(lid, dst))| {
                let eid = if self.has_edge_ids {
                    self.buffer_out_edge_ids
                        .get(idx)
                        .and_then(|e| e.get(k))
                        .copied()
                        .unwrap_or(0)
                } else {
                    0
                };
                let w = if self.has_weights {
                    self.buffer_out_weights
                        .get(idx)
                        .and_then(|ws| ws.get(k))
                        .copied()
                        .unwrap_or(1.0)
                } else {
                    1.0
                };
                (lid, dst, eid, w)
            });
        dense.chain(buffer)
    }
}

/// Extract the `"weight"` property from an edge's stored property image.
///
/// Reads the native tagged object and a plain MessagePack map alike. An
/// Integer, Float or Decimal weight is the weight, a Decimal rounded to the
/// nearest `f64`. Returns 1.0 when the properties are empty or malformed,
/// carry no `"weight"`, or carry a non-numeric one.
pub fn extract_weight_from_properties(properties: &[u8]) -> f64 {
    if properties.is_empty() {
        return 1.0;
    }
    let Ok(view) = nodedb_types::ObjectView::new(properties) else {
        return 1.0;
    };
    match view.get("weight") {
        Ok(Some(value)) => crate::properties::property_weight(&value).unwrap_or(1.0),
        Ok(None) | Err(_) => 1.0,
    }
}

#[cfg(test)]
#[path = "weights_tests.rs"]
mod tests;
