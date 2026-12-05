// SPDX-License-Identifier: Apache-2.0

//! Edge-ID- and collection-tagged raw CSR iteration helpers.

use super::types::CsrIndex;

impl CsrIndex {
    /// Raw u32 iteration over live outbound edges yielding `(label, dst, edge_id)`.
    pub(crate) fn dense_iter_out_with_id(
        &self,
        node: u32,
    ) -> impl Iterator<Item = (u32, u32, u32)> + '_ {
        let dense = self
            .dense_out_edges_eid(node)
            .filter(move |&(lid, dst, coll, eid)| {
                !self.deleted_edges.contains(&(node, lid, dst, coll, eid))
            })
            .map(|(lid, dst, _coll, eid)| (lid, dst, eid));
        let idx = node as usize;
        let buf = self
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
                (lid, dst, eid)
            });
        dense.chain(buf)
    }

    /// Raw u32 iteration over live inbound edges yielding `(label, src, edge_id)`.
    pub(crate) fn dense_iter_in_with_id(
        &self,
        node: u32,
    ) -> impl Iterator<Item = (u32, u32, u32)> + '_ {
        let dense = self
            .dense_in_edges_eid(node)
            .filter(move |&(lid, src, coll, eid)| {
                !self.deleted_edges.contains(&(src, lid, node, coll, eid))
            })
            .map(|(lid, src, _coll, eid)| (lid, src, eid));
        let idx = node as usize;
        let buf = self
            .buffer_in
            .get(idx)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .enumerate()
            .map(move |(k, &(lid, src))| {
                let eid = if self.has_edge_ids {
                    self.buffer_in_edge_ids
                        .get(idx)
                        .and_then(|e| e.get(k))
                        .copied()
                        .unwrap_or(0)
                } else {
                    0
                };
                (lid, src, eid)
            });
        dense.chain(buf)
    }

    /// Collection- and edge-ID-tagged iteration over live outbound edges
    /// yielding `(label, dst, collection, edge_id)`.
    pub(crate) fn dense_iter_out_coll_eid(&self, node: u32) -> Vec<(u32, u32, u32, u32)> {
        let mut out: Vec<(u32, u32, u32, u32)> = self
            .dense_out_edges_eid(node)
            .filter(|&(lid, dst, coll, eid)| {
                !self.deleted_edges.contains(&(node, lid, dst, coll, eid))
            })
            .collect();
        let idx = node as usize;
        if idx < self.buffer_out.len() {
            for (k, &(lid, dst)) in self.buffer_out[idx].iter().enumerate() {
                let coll = self
                    .buffer_out_collections
                    .get(idx)
                    .and_then(|c| c.get(k))
                    .copied()
                    .unwrap_or(0);
                let eid = if self.has_edge_ids {
                    self.buffer_out_edge_ids
                        .get(idx)
                        .and_then(|e| e.get(k))
                        .copied()
                        .unwrap_or(0)
                } else {
                    0
                };
                out.push((lid, dst, coll, eid));
            }
        }
        out
    }

    /// Collection- and edge-ID-tagged iteration over live inbound edges
    /// yielding `(label, src, collection, edge_id)`.
    pub(crate) fn dense_iter_in_coll_eid(&self, node: u32) -> Vec<(u32, u32, u32, u32)> {
        let mut out: Vec<(u32, u32, u32, u32)> = self
            .dense_in_edges_eid(node)
            .filter(|&(lid, src, coll, eid)| {
                !self.deleted_edges.contains(&(src, lid, node, coll, eid))
            })
            .collect();
        let idx = node as usize;
        if idx < self.buffer_in.len() {
            for (k, &(lid, src)) in self.buffer_in[idx].iter().enumerate() {
                let coll = self
                    .buffer_in_collections
                    .get(idx)
                    .and_then(|c| c.get(k))
                    .copied()
                    .unwrap_or(0);
                let eid = if self.has_edge_ids {
                    self.buffer_in_edge_ids
                        .get(idx)
                        .and_then(|e| e.get(k))
                        .copied()
                        .unwrap_or(0)
                } else {
                    0
                };
                out.push((lid, src, coll, eid));
            }
        }
        out
    }
}
