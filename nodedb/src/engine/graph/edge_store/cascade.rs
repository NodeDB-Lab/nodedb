// SPDX-License-Identifier: BUSL-1.1

//! Node-level edge reads.
//!
//! A delete never cascades here: its transaction tombstones the edges it
//! removes with `EdgeDelete`, or cuts the collection with `TruncateEdges`
//! for a TRUNCATE.

use super::store::{Direction, EdgeStore};
use super::temporal::NeighborsAsOfParams;
use nodedb_types::TenantId;

impl EdgeStore {
    /// Every live edge of `collection` with `node` as source or destination,
    /// as `(src, label, dst, edge_id)` in sorted order. A node delete's guard compares
    /// it against the edges the planner read with a current-state
    /// `TemporalNeighbors`, which reads through [`EdgeStore::node_edges_as_of`]
    /// too.
    pub fn live_edges_of_node(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
        node: &str,
    ) -> crate::Result<Vec<(String, String, String, String)>> {
        self.node_edges_as_of(
            NeighborsAsOfParams {
                db,
                tid,
                collection,
                node,
                label_filter: None,
                cutoff_ordinal: i64::MAX,
                valid_at_ms: None,
            },
            Direction::Both,
        )
    }

    /// The edges of `params.node` in `direction` that are visible at the
    /// cutoffs of `params`, as `(src, label, dst, edge_id)` in sorted order. A
    /// self-loop appears once.
    pub fn node_edges_as_of(
        &self,
        params: NeighborsAsOfParams<'_>,
        direction: Direction,
    ) -> crate::Result<Vec<(String, String, String, String)>> {
        let mut edges = std::collections::BTreeSet::new();
        if matches!(direction, Direction::Out | Direction::Both) {
            for edge in self.neighbors_out_as_of(params)? {
                edges.insert((edge.src_id, edge.label, edge.dst_id, edge.edge_id));
            }
        }
        if matches!(direction, Direction::In | Direction::Both) {
            for edge in self.neighbors_in_as_of(params)? {
                edges.insert((edge.src_id, edge.label, edge.dst_id, edge.edge_id));
            }
        }
        Ok(edges.into_iter().collect())
    }
}

#[cfg(test)]
#[path = "cascade_tests.rs"]
mod tests;
