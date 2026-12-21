// SPDX-License-Identifier: BUSL-1.1

//! Physical edge recording for subgraph traversal.
//!
//! A `NeighborsMulti` row is `(frontier node, label, neighbour)` in either
//! direction, so a row carries no orientation of its own. The walk expands
//! each direction in its own pass and records each row in the orientation
//! of that pass.

use std::collections::{HashMap, HashSet};

use nodedb_types::Value;

use super::neighbor_rows::NeighborRow;
use crate::engine::graph::edge_store::Direction;

/// The direction of one expansion pass.
#[derive(Clone, Copy)]
pub(super) enum EdgeOrientation {
    Out,
    In,
}

impl EdgeOrientation {
    /// The passes one hop in `direction` runs. `Both` expands outgoing, then
    /// incoming, edges over the same frontier.
    pub(super) fn passes(direction: Direction) -> &'static [EdgeOrientation] {
        match direction {
            Direction::Out => &[EdgeOrientation::Out],
            Direction::In => &[EdgeOrientation::In],
            Direction::Both => &[EdgeOrientation::Out, EdgeOrientation::In],
        }
    }

    pub(super) fn direction(self) -> Direction {
        match self {
            Self::Out => Direction::Out,
            Self::In => Direction::In,
        }
    }
}

/// One physical edge a walk crossed.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WalkEdge {
    pub src: String,
    pub label: String,
    pub dst: String,
    pub id: String,
    /// The edge's property object, when the walk returns properties.
    pub properties: Option<HashMap<String, Value>>,
}

/// The edges a walk crossed, each physical edge once, in first-crossed
/// order.
#[derive(Default)]
pub(super) struct PhysicalEdges {
    edges: Vec<WalkEdge>,
    seen: HashSet<(String, String, String, String)>,
}

impl PhysicalEdges {
    /// Record the rows of one pass. An incoming row is flipped to its
    /// physical `(neighbour, label, frontier node)` orientation.
    pub(super) fn record(&mut self, rows: Vec<NeighborRow>, orientation: EdgeOrientation) {
        for row in rows {
            let NeighborRow {
                src: frontier_node,
                label,
                node: neighbor,
                id,
                properties,
                weight: _,
            } = row;
            let (src, dst) = match orientation {
                EdgeOrientation::Out => (frontier_node, neighbor),
                EdgeOrientation::In => (neighbor, frontier_node),
            };
            if self
                .seen
                .insert((src.clone(), label.clone(), dst.clone(), id.clone()))
            {
                self.edges.push(WalkEdge {
                    src,
                    label,
                    dst,
                    id,
                    properties,
                });
            }
        }
    }

    pub(super) fn into_vec(self) -> Vec<WalkEdge> {
        self.edges
    }
}

#[cfg(test)]
#[path = "subgraph_edges_tests.rs"]
mod tests;
