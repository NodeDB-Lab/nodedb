// SPDX-License-Identifier: BUSL-1.1

//! Per-transaction staging overlay for GRAPH writes.
//!
//! Graph is the first engine whose unit-of-mutation is NOT a single
//! surrogate-addressed row: an edge's identity is the string tuple
//! `(src_id, label, dst_id)` (the same identity the durable `EdgeStore` /
//! `ShardedCsrIndex` key by), and a node-label mutation touches a bitset
//! keyed by a raw node id, not a surrogate. Neither fits `super::TxnOverlay`
//! (which is keyed by `u32` surrogate), so this is a parallel, independent
//! overlay type held alongside it on `CoreLoop` (`graph_txn_overlays`).
//!
//! Scope: this overlay serves read-your-own-writes for Neighbors, Hop and
//! the `NeighborsMulti` hops of the walk coordinators, and COMMIT resolves
//! the staged edges and labels into the transaction's redo record, which
//! the redo install applies. It is dropped at commit or rollback, same
//! lifecycle as `super::TxnOverlay`.
//!
//! Edges and label deltas live in tiered maps: a hot tier in RAM and sorted
//! runs in the transaction's spill directory. Past `[tuning.query]
//! max_txn_overlay_bytes` of hot entries, the overlay spills.
//!
//! This file owns the type itself plus the savepoint undo journal
//! (`record_edge_undo` / `record_labels_undo` / `rollback_to`). Edge staging
//! and node-label staging live in the sibling `edges` and `labels` modules;
//! hot-tier accounting lives in `memory`.

use std::collections::HashMap;

use super::super::lease::{LeaseStamp, SystemFromLatch};
use super::types::{EdgeKey, EdgeSlot, GraphCollKey, GraphCollectionOverlay, NodeLabelDelta};
use crate::data::executor::handlers::spill::tiered::{SpillSpace, SpillWeight, UndoJournal};

/// One staged slot's hot state captured immediately before a mutation
/// overwrote it, with the hot version's seq. A rollback restores it.
#[derive(Debug, Clone, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(super) enum GraphOverlayUndo {
    Edge {
        coll_key: GraphCollKey,
        key: EdgeKey,
        prev: Option<(EdgeSlot, u64)>,
    },
    NodeLabels {
        coll_key: GraphCollKey,
        node_id: String,
        prev: Option<(NodeLabelDelta, u64)>,
    },
    NodeBinding {
        coll_key: GraphCollKey,
        node_id: String,
        surrogate: u32,
        prev_surrogate: Option<u32>,
        prev_node: Option<String>,
    },
}

impl SpillWeight for GraphOverlayUndo {
    fn spill_weight(&self) -> usize {
        std::mem::size_of::<GraphOverlayUndo>()
            + match self {
                GraphOverlayUndo::Edge {
                    coll_key,
                    key,
                    prev,
                } => {
                    coll_key.2.len()
                        + key.spill_weight()
                        + prev.as_ref().map_or(0, |(slot, _)| slot.spill_weight())
                }
                GraphOverlayUndo::NodeLabels {
                    coll_key,
                    node_id,
                    prev,
                } => {
                    coll_key.2.len()
                        + node_id.len()
                        + prev.as_ref().map_or(0, |(delta, _)| delta.spill_weight())
                }
                GraphOverlayUndo::NodeBinding {
                    coll_key,
                    node_id,
                    prev_node,
                    ..
                } => coll_key.2.len() + node_id.len() + prev_node.as_ref().map_or(0, String::len),
            }
    }
}

/// Per-transaction GRAPH staging overlay: holds not-yet-durable edge puts,
/// tombstones and node-label deltas for every collection touched by the
/// transaction.
#[derive(Debug)]
pub struct GraphTxnOverlay {
    pub(super) collections: HashMap<GraphCollKey, GraphCollectionOverlay>,
    /// The undo journal. Every mutator appends here before it stages, so no
    /// mutation escapes it.
    pub(super) journal: UndoJournal<GraphOverlayUndo>,
    /// Ordinal-clock stamp of the last time this transaction touched its
    /// GRAPH overlay. Read by the lease reaper alongside the other overlays'
    /// stamps: a refresh on ANY overlay keeps the transaction alive.
    last_touch: LeaseStamp,
    /// Frozen system-time ordinal used by both live transaction apply and WAL
    /// redo. Separate from lease liveness so refreshes cannot change history.
    resolved_system_from: SystemFromLatch,
    /// The spill directory, the hot-tier threshold, and the lookup reader.
    pub(super) space: SpillSpace,
    /// Set when a spill or a rollback failed part way: every later call
    /// fails with this text.
    pub(super) poisoned: Option<String>,
}

#[cfg(test)]
impl Default for GraphTxnOverlay {
    fn default() -> Self {
        Self::new()
    }
}

impl GraphTxnOverlay {
    /// An overlay that spills into `space`.
    pub(in crate::data::executor) fn with_spill(space: SpillSpace) -> Self {
        Self {
            collections: HashMap::new(),
            journal: UndoJournal::default(),
            last_touch: LeaseStamp::default(),
            resolved_system_from: SystemFromLatch::default(),
            space,
            poisoned: None,
        }
    }

    /// An overlay that never spills, for tests.
    #[cfg(test)]
    pub fn new() -> Self {
        Self::with_spill(SpillSpace::never_spills())
    }

    /// Refresh the graph overlay's lease stamp to `ord`. See
    /// `super::super::staged::TxnOverlay::touch`.
    pub fn touch(&self, ord: i64) {
        self.last_touch.touch(ord);
    }

    /// The graph overlay's last lease stamp (0 if never touched).
    pub fn last_touch(&self) -> i64 {
        self.last_touch.last_touch()
    }

    /// Freeze the graph transaction's system-time ordinal on first resolve.
    /// Retries return the same value byte-for-byte.
    pub fn freeze_system_from(&self, candidate: i64) -> i64 {
        self.resolved_system_from.freeze(candidate)
    }

    pub fn resolved_system_from(&self) -> Option<i64> {
        self.resolved_system_from.resolved()
    }

    /// Fail when an earlier spill or rollback left the overlay unusable.
    pub fn check_healthy(&self) -> crate::Result<()> {
        self.guard()
    }

    /// Fail when an earlier spill or rollback left the overlay unusable.
    pub(super) fn guard(&self) -> crate::Result<()> {
        match &self.poisoned {
            None => Ok(()),
            Some(reason) => Err(crate::Error::Internal {
                detail: format!(
                    "graph staging overlay is unusable after a spill error: {reason}; \
                     roll the transaction back"
                ),
            }),
        }
    }

    /// Record an edge slot's hot state before a staged mutation overwrites
    /// it. Returns the journal position the mutation's version carries.
    pub(super) fn record_edge_undo(
        &mut self,
        coll_key: &GraphCollKey,
        key: &EdgeKey,
    ) -> crate::Result<u64> {
        self.guard()?;
        let prev = self.collections.get(coll_key).and_then(|overlay| {
            overlay
                .edges
                .hot(key)
                .map(|hot| (hot.value.clone(), hot.seq))
        });
        Ok(self.journal.push(GraphOverlayUndo::Edge {
            coll_key: coll_key.clone(),
            key: key.clone(),
            prev,
        }))
    }

    /// Record a node's hot label-delta state before a staged mutation
    /// overwrites it. Returns the journal position.
    pub(super) fn record_labels_undo(
        &mut self,
        coll_key: &GraphCollKey,
        node_id: &str,
    ) -> crate::Result<u64> {
        self.guard()?;
        let prev = self.collections.get(coll_key).and_then(|overlay| {
            overlay
                .node_labels
                .hot(node_id)
                .map(|hot| (hot.value.clone(), hot.seq))
        });
        Ok(self.journal.push(GraphOverlayUndo::NodeLabels {
            coll_key: coll_key.clone(),
            node_id: node_id.to_string(),
            prev,
        }))
    }

    /// Current length of the graph overlay undo journal: the savepoint
    /// marker a later `rollback_to` rewinds toward.
    pub fn journal_len(&self) -> usize {
        self.journal.next_seq() as usize
    }

    /// Revert every staged graph mutation recorded at or after `marker`.
    /// Every version written since is dropped from the hot tier and the
    /// runs, and the journal restores the hot versions the mutations
    /// overwrote, newest first. A `marker` at or beyond the current length
    /// is a no-op. A spill-file error part way leaves the overlay unusable.
    pub fn rollback_to(&mut self, marker: usize) -> crate::Result<()> {
        self.guard()?;
        if marker >= self.journal_len() {
            return Ok(());
        }
        let result = self.rollback_tiers(marker as u64);
        if let Err(e) = &result {
            self.poisoned = Some(e.to_string());
        }
        result
    }

    fn rollback_tiers(&mut self, bound: u64) -> crate::Result<()> {
        for overlay in self.collections.values_mut() {
            overlay.rollback(bound, &mut self.space)?;
        }
        let collections = &mut self.collections;
        self.journal
            .rollback(bound, &mut self.space, |undo| match undo {
                GraphOverlayUndo::Edge {
                    coll_key,
                    key,
                    prev,
                } => {
                    if let Some(overlay) = collections.get_mut(&coll_key) {
                        overlay.edges.restore(key, prev);
                    }
                }
                GraphOverlayUndo::NodeLabels {
                    coll_key,
                    node_id,
                    prev,
                } => {
                    if let Some(overlay) = collections.get_mut(&coll_key) {
                        overlay.node_labels.restore(node_id, prev);
                    }
                }
                GraphOverlayUndo::NodeBinding {
                    coll_key,
                    node_id,
                    surrogate,
                    prev_surrogate,
                    prev_node,
                } => {
                    if let Some(overlay) = collections.get_mut(&coll_key) {
                        overlay.node_to_surrogate.remove(&node_id);
                        overlay.surrogate_to_node.remove(&surrogate);
                        if let Some(old_s) = prev_surrogate {
                            overlay.node_to_surrogate.insert(node_id.clone(), old_s);
                            overlay.surrogate_to_node.insert(old_s, node_id);
                        }
                        if let Some(old_n) = prev_node {
                            overlay.node_to_surrogate.insert(old_n.clone(), surrogate);
                            overlay.surrogate_to_node.insert(surrogate, old_n);
                        }
                    }
                }
            })
    }
}

#[cfg(test)]
#[path = "txn_overlay_tests.rs"]
mod tests;
