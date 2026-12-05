// SPDX-License-Identifier: BUSL-1.1

//! Types for variable-length BFS and neighbor collection.

use crate::engine::graph::csr::CsrIndex;
use crate::engine::graph::edge_store::Direction;

/// Hard cap on results returned from a single variable-length expansion.
pub(super) const MAX_VARLEN_RESULTS: usize = 100_000;

/// Hard cap on live frontier size at any hop.
pub(super) const MAX_VARLEN_FRONTIER: usize = 100_000;

/// Tunable caps for a single variable-length expansion.
#[derive(Debug, Clone, Copy)]
pub struct VarLenCaps {
    /// Max emitted results before truncation fires.
    pub max_results: usize,
    /// Max live frontier (per-hop) before truncation fires.
    pub max_frontier: usize,
}

impl VarLenCaps {
    /// Build the caps from node graph tuning.
    pub fn from_graph_tuning(tuning: &nodedb_types::config::tuning::GraphTuning) -> Self {
        Self {
            max_results: tuning.varlen_max_results,
            max_frontier: tuning.varlen_max_frontier,
        }
    }
}

impl Default for VarLenCaps {
    fn default() -> Self {
        Self {
            max_results: MAX_VARLEN_RESULTS,
            max_frontier: MAX_VARLEN_FRONTIER,
        }
    }
}

/// Where a capped expansion should resume from on the next round.
#[derive(Debug, Clone)]
pub(super) struct VarLenCursor {
    pub frontier: Vec<(String, String)>,
    pub depth: usize,
}

/// Result of a variable-length expansion.
pub(super) struct VarLenExpansion {
    pub results: Vec<(u32, String)>,
    pub named_results: Vec<(super::varlen_named::NameOrId, String)>,
    pub cursor: Option<VarLenCursor>,
    pub boundary: Vec<(String, String, usize)>,
}

/// Pattern-shape parameters for a variable-length BFS expansion.
pub(super) struct VarLenPattern<'a> {
    pub label_filter: Option<&'a str>,
    pub direction: Direction,
    pub min_hops: usize,
    pub max_hops: usize,
    pub want_path: bool,
    pub collection_filter: CollectionFilter,
}

/// Collection scoping applied to graph edge traversal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum CollectionFilter {
    /// No `IN '<collection>'` clause — traverse edges of every collection.
    #[default]
    Unscoped,
    /// Traverse only edges tagged with this collection id.
    Only(u32),
    /// Named collection has no edges in this partition — match nothing.
    Empty,
}

/// One crossed edge from the node a hop expands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OrientedNeighbor {
    pub label: u32,
    /// The node at the edge's other end.
    pub other: u32,
    /// `true` when the expanded node is the edge's source, `false` when it
    /// is the destination.
    pub outgoing: bool,
    /// The collection the edge is stored under (`CsrIndex::collection_name`).
    pub collection: u32,
    /// Interned parallel-edge identifier index (`CsrIndex::edge_id_name`).
    pub edge_id: u32,
}

/// Resolve a query's `IN '<collection>'` clause to a [`CollectionFilter`].
pub(super) fn resolve_collection_filter(
    collection: Option<&str>,
    csr: &CsrIndex,
) -> CollectionFilter {
    match collection {
        None => CollectionFilter::Unscoped,
        Some(c) => match csr.collection_id(c) {
            Some(id) => CollectionFilter::Only(id),
            None => CollectionFilter::Empty,
        },
    }
}

/// The filter of a query's `IN '<collection>'` clause.
pub(super) fn query_collection_filter(
    query: &crate::engine::graph::pattern::ast::MatchQuery,
    stored: Option<&str>,
    csr: &CsrIndex,
) -> CollectionFilter {
    match (&query.collection, stored) {
        (None, _) => CollectionFilter::Unscoped,
        (Some(_), Some(stored)) => resolve_collection_filter(Some(stored), csr),
        (Some(_), None) => CollectionFilter::Empty,
    }
}
