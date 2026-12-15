// SPDX-License-Identifier: Apache-2.0

//! Collection-scoped removal of edges and surrogate bindings from [`CsrIndex`].

use super::types::CsrIndex;
use crate::csr::dense_array::DenseArray;
use crate::csr::rebuild::journal::{CsrWriteOp, OpOutcome};

struct BufferDirection<'a> {
    edges: &'a mut [Vec<(u32, u32)>],
    collections: &'a mut [Vec<u32>],
    weights: &'a mut [Vec<f64>],
    edge_ids: &'a mut [Vec<u32>],
}

struct DenseDirection<'a> {
    offsets: &'a mut Vec<u32>,
    targets: &'a mut DenseArray<u32>,
    labels: &'a mut DenseArray<u32>,
    collections: &'a mut Vec<u32>,
    weights: &'a mut Option<DenseArray<f64>>,
    edge_ids: &'a mut Option<DenseArray<u32>>,
}

impl CsrIndex {
    /// Remove all edges, deleted-edge tombstones, and surrogate bindings
    /// belonging to `collection`.
    ///
    /// Preserves interned nodes and tenant-wide node labels while physically
    /// stripping every edge tagged with `collection` from both dense arrays and
    /// mutable buffers so a recreated collection of the same name starts empty.
    pub fn remove_collection(&mut self, collection: &str) {
        self.apply_remove_collection(collection);
        self.journal_record(
            || CsrWriteOp::RemoveCollection {
                collection: collection.to_string(),
            },
            OpOutcome::Applied,
        );
    }

    /// Unjournaled removal of all edges, tombstones, and surrogates for `collection`.
    pub(crate) fn apply_remove_collection(&mut self, collection: &str) {
        let Some(cid) = self.collection_id(collection) else {
            return;
        };
        let old_count = self.id_to_collection.len() as u32;
        let has_trailing = cid + 1 < old_count;

        // Clear surrogates for `cid` first, then decrement any surviving `c > cid`.
        self.apply_clear_collection_surrogates(collection);
        if has_trailing {
            self.remap_collection_surrogates_above(cid);
        }

        self.prune_deleted_edges_for_collection(cid, has_trailing);

        let node_count = self.id_to_node.len();
        let (added_out, removed_out) = strip_buffer_direction(
            cid,
            has_trailing,
            self.has_weights,
            self.has_edge_ids,
            BufferDirection {
                edges: &mut self.buffer_out,
                collections: &mut self.buffer_out_collections,
                weights: &mut self.buffer_out_weights,
                edge_ids: &mut self.buffer_out_edge_ids,
            },
        );
        let (added_in, removed_in) = strip_buffer_direction(
            cid,
            has_trailing,
            self.has_weights,
            self.has_edge_ids,
            BufferDirection {
                edges: &mut self.buffer_in,
                collections: &mut self.buffer_in_collections,
                weights: &mut self.buffer_in_weights,
                edge_ids: &mut self.buffer_in_edge_ids,
            },
        );
        self.buffer_bytes = self.buffer_bytes + added_out + added_in - (removed_out + removed_in);
        strip_dense_direction(
            node_count,
            cid,
            has_trailing,
            DenseDirection {
                offsets: &mut self.out_offsets,
                targets: &mut self.out_targets,
                labels: &mut self.out_labels,
                collections: &mut self.out_collections,
                weights: &mut self.out_weights,
                edge_ids: &mut self.out_edge_ids,
            },
        );
        strip_dense_direction(
            node_count,
            cid,
            has_trailing,
            DenseDirection {
                offsets: &mut self.in_offsets,
                targets: &mut self.in_targets,
                labels: &mut self.in_labels,
                collections: &mut self.in_collections,
                weights: &mut self.in_weights,
                edge_ids: &mut self.in_edge_ids,
            },
        );

        self.collection_to_id.remove(collection);
        if (cid as usize) < self.id_to_collection.len() {
            let removed = self.id_to_collection.remove(cid as usize);
            self.remove_interned_string(&removed);
        }
        if has_trailing {
            for id in self.collection_to_id.values_mut() {
                if *id > cid {
                    *id -= 1;
                }
            }
        }
    }

    fn remap_collection_surrogates_above(&mut self, cid: u32) {
        if !self.collection_surrogates.is_empty() {
            let old = std::mem::take(&mut self.collection_surrogates);
            self.collection_surrogates = old
                .into_iter()
                .map(|((c, local), raw)| {
                    let remapped = if c > cid { c - 1 } else { c };
                    ((remapped, local), raw)
                })
                .collect();
        }
        for (c, _) in self.surrogate_to_local.values_mut() {
            if *c > cid {
                *c -= 1;
            }
        }
    }

    fn prune_deleted_edges_for_collection(&mut self, cid: u32, has_trailing: bool) {
        if self.deleted_edges.is_empty() {
            return;
        }
        if !has_trailing {
            self.deleted_edges.retain(|&(_, _, _, c, _)| c != cid);
            return;
        }
        let old = std::mem::take(&mut self.deleted_edges);
        self.deleted_edges = old
            .into_iter()
            .filter_map(|(src, lid, dst, coll, eid)| {
                if coll == cid {
                    None
                } else if coll > cid {
                    Some((src, lid, dst, coll - 1, eid))
                } else {
                    Some((src, lid, dst, coll, eid))
                }
            })
            .collect();
    }
}

/// Remove buffered edges tagged with `cid` and decrement tags above `cid`.
///
/// Returns `(added_bytes, removed_bytes)` across all modified node buffers.
fn strip_buffer_direction(
    cid: u32,
    has_trailing: bool,
    has_weights: bool,
    has_edge_ids: bool,
    dir: BufferDirection<'_>,
) -> (usize, usize) {
    use std::mem::size_of;
    let BufferDirection {
        edges,
        collections,
        weights,
        edge_ids,
    } = dir;
    let mut added = 0usize;
    let mut removed = 0usize;
    for (node, buf) in edges.iter_mut().enumerate() {
        let Some(colls) = collections.get_mut(node) else {
            continue;
        };
        let buf_len = buf.len();
        let has_implicit_zero = colls.len() < buf_len;
        let touches_node = colls.iter().any(|&c| c == cid || (has_trailing && c > cid))
            || (cid == 0 && has_implicit_zero);
        if !touches_node {
            continue;
        }
        let before = buf_len * size_of::<(u32, u32)>()
            + colls.len() * size_of::<u32>()
            + weights.get(node).map_or(0, |w| w.len() * size_of::<f64>())
            + edge_ids.get(node).map_or(0, |e| e.len() * size_of::<u32>());
        {
            let mut w_opt = has_weights.then(|| weights.get_mut(node)).flatten();
            let mut e_opt = has_edge_ids.then(|| edge_ids.get_mut(node)).flatten();
            let mut write = 0usize;
            for read in 0..buf_len {
                let c = colls.get(read).copied().unwrap_or(0);
                if c == cid {
                    continue;
                }
                let remapped = if c > cid { c - 1 } else { c };
                if write != read {
                    buf[write] = buf[read];
                    if let Some(ws) = w_opt.as_deref_mut()
                        && read < ws.len()
                    {
                        ws[write] = ws[read];
                    }
                    if let Some(es) = e_opt.as_deref_mut()
                        && read < es.len()
                    {
                        es[write] = es[read];
                    }
                }
                if write < colls.len() {
                    colls[write] = remapped;
                } else {
                    colls.push(remapped);
                }
                write += 1;
            }
            buf.truncate(write);
            if colls.len() > write {
                colls.truncate(write);
            }
            if let Some(ws) = w_opt
                && ws.len() > write
            {
                ws.truncate(write);
            }
            if let Some(es) = e_opt
                && es.len() > write
            {
                es.truncate(write);
            }
        }
        let after = buf.len() * size_of::<(u32, u32)>()
            + colls.len() * size_of::<u32>()
            + weights.get(node).map_or(0, |w| w.len() * size_of::<f64>())
            + edge_ids.get(node).map_or(0, |e| e.len() * size_of::<u32>());
        if after >= before {
            added += after - before;
        } else {
            removed += before - after;
        }
    }
    (added, removed)
}

/// Strip dense edges tagged with `cid` and decrement tags above `cid`.
///
/// Leaves zero-copy dense target/label/weight/edge-id arrays untouched when
/// `cid` has no dense edges in this direction.
fn strip_dense_direction(node_count: usize, cid: u32, has_trailing: bool, dir: DenseDirection<'_>) {
    let DenseDirection {
        offsets,
        targets,
        labels,
        collections,
        weights,
        edge_ids,
    } = dir;
    let edge_len = targets.len();
    let has_cid =
        edge_len > 0 && (collections.contains(&cid) || (cid == 0 && collections.len() < edge_len));
    if !has_cid {
        if has_trailing {
            for c in collections.iter_mut() {
                if *c > cid {
                    *c -= 1;
                }
            }
        }
        return;
    }

    let mut new_offsets = Vec::with_capacity(node_count + 1);
    let mut new_targets = Vec::new();
    let mut new_labels = Vec::new();
    let mut new_collections = Vec::new();
    let mut new_weights = weights.as_ref().map(|_| Vec::new());
    let mut new_edge_ids = edge_ids.as_ref().map(|_| Vec::new());

    for node in 0..node_count {
        new_offsets.push(new_targets.len() as u32);
        let (start, end) = if node + 1 < offsets.len() {
            (offsets[node] as usize, offsets[node + 1] as usize)
        } else {
            (0, 0)
        };
        let end = end.min(edge_len);
        let start = start.min(end);
        for i in start..end {
            let coll = collections.get(i).copied().unwrap_or(0);
            if coll == cid {
                continue;
            }
            new_targets.push(targets[i]);
            new_labels.push(labels.get(i).copied().unwrap_or(0));
            new_collections.push(if coll > cid { coll - 1 } else { coll });
            if let (Some(dst_w), Some(src_w)) = (new_weights.as_mut(), weights.as_deref()) {
                dst_w.push(src_w.get(i).copied().unwrap_or(1.0));
            }
            if let (Some(dst_e), Some(src_e)) = (new_edge_ids.as_mut(), edge_ids.as_deref()) {
                dst_e.push(src_e.get(i).copied().unwrap_or(0));
            }
        }
    }
    new_offsets.push(new_targets.len() as u32);

    *offsets = new_offsets;
    *targets = new_targets.into();
    *labels = new_labels.into();
    *collections = new_collections;
    if let Some(nw) = new_weights {
        *weights = Some(nw.into());
    }
    if let Some(ne) = new_edge_ids {
        *edge_ids = Some(ne.into());
    }
}
