// SPDX-License-Identifier: BUSL-1.1

//! Variable-length path expansion and neighbor collection.

use std::collections::HashSet;

use super::varlen_named;
use crate::engine::graph::csr::{CsrIndex, GraphOverlayDelta};
use crate::engine::graph::edge_store::Direction;

pub use super::expansion_types::VarLenCaps;
pub(super) use super::expansion_types::{
    CollectionFilter, OrientedNeighbor, VarLenCursor, VarLenExpansion, VarLenPattern,
    query_collection_filter, resolve_collection_filter,
};

/// Return `csr.node_name_raw(node).to_string()` when `want_path`, else `""`.
#[inline]
fn node_name_or_empty(csr: &CsrIndex, node: u32, want_path: bool) -> String {
    if want_path {
        csr.node_name_raw(node).to_string()
    } else {
        String::new()
    }
}

/// Variable-length path expansion via iterative BFS with **global** per-node
/// dedup — the from-scratch entry point.
pub(super) fn expand_variable_length(
    csr: &CsrIndex,
    source: u32,
    pattern: &VarLenPattern<'_>,
    caps: VarLenCaps,
    overlay: Option<&GraphOverlayDelta>,
) -> VarLenExpansion {
    let mut results: Vec<(u32, String)> = Vec::new();
    if pattern.max_hops == 0 {
        if pattern.min_hops == 0 {
            results.push((source, node_name_or_empty(csr, source, pattern.want_path)));
        }
        return VarLenExpansion {
            results,
            named_results: Vec::new(),
            cursor: None,
            boundary: Vec::new(),
        };
    }

    if let Some(ov) = overlay
        && !ov.is_empty()
    {
        return varlen_named::expand_named(csr, source, pattern, caps, ov);
    }

    let src_name = node_name_or_empty(csr, source, pattern.want_path);
    let mut visited: HashSet<u32> = HashSet::new();
    visited.insert(source);

    if pattern.min_hops == 0 {
        results.push((source, src_name.clone()));
    }

    let frontier: Vec<(u32, String)> = vec![(source, src_name)];
    run_bfs(csr, results, visited, frontier, 1, pattern, caps)
}

/// Resume a previously-capped variable-length expansion from a [`VarLenCursor`].
pub(super) fn resume_variable_length(
    csr: &CsrIndex,
    cursor: &VarLenCursor,
    pattern: &VarLenPattern<'_>,
    caps: VarLenCaps,
    overlay: Option<&GraphOverlayDelta>,
) -> VarLenExpansion {
    if let Some(ov) = overlay
        && !ov.is_empty()
    {
        return varlen_named::resume_named(csr, cursor, pattern, caps, ov);
    }

    let mut visited: HashSet<u32> = HashSet::new();
    let mut frontier: Vec<(u32, String)> = Vec::with_capacity(cursor.frontier.len());
    for (name, path) in &cursor.frontier {
        let Some(local_id) = csr.node_id_raw(name) else {
            continue;
        };
        if !visited.insert(local_id) {
            continue;
        }
        frontier.push((local_id, path.clone()));
    }

    run_bfs(
        csr,
        Vec::new(),
        visited,
        frontier,
        cursor.depth,
        pattern,
        caps,
    )
}

/// Shared BFS driver for both the from-scratch and resume paths.
fn run_bfs(
    csr: &CsrIndex,
    mut results: Vec<(u32, String)>,
    mut visited: HashSet<u32>,
    mut frontier: Vec<(u32, String)>,
    start_depth: usize,
    pattern: &VarLenPattern<'_>,
    caps: VarLenCaps,
) -> VarLenExpansion {
    let mut cursor: Option<VarLenCursor> = None;
    let mut boundary: Vec<(String, String, usize)> = Vec::new();

    for depth in start_depth..=pattern.max_hops {
        if frontier.is_empty() {
            break;
        }

        let mut next_frontier: Vec<(u32, String)> = Vec::new();

        for (node, path) in &frontier {
            let neighbors = collect_neighbors(
                csr,
                *node,
                pattern.label_filter,
                pattern.direction,
                pattern.collection_filter,
            );
            if neighbors.is_empty() {
                boundary.push((csr.node_name_raw(*node).to_string(), path.clone(), depth));
                continue;
            }
            for (_, dst) in neighbors {
                if !visited.insert(dst) {
                    continue;
                }

                let new_path = if pattern.want_path {
                    let dst_name = csr.node_name_raw(dst).to_string();
                    format!("{path}->{dst_name}")
                } else {
                    String::new()
                };

                if depth >= pattern.min_hops {
                    results.push((dst, new_path.clone()));
                }

                if depth < pattern.max_hops {
                    next_frontier.push((dst, new_path));
                }
            }
        }

        let cap_hit = results.len() >= caps.max_results || next_frontier.len() >= caps.max_frontier;
        if cap_hit {
            if depth < pattern.max_hops && !next_frontier.is_empty() {
                let named_frontier: Vec<(String, String)> = next_frontier
                    .into_iter()
                    .map(|(local_id, path)| (csr.node_name_raw(local_id).to_string(), path))
                    .collect();
                cursor = Some(VarLenCursor {
                    frontier: named_frontier,
                    depth: depth + 1,
                });
            }
            break;
        }

        frontier = next_frontier;
    }

    VarLenExpansion {
        results,
        named_results: Vec::new(),
        cursor,
        boundary,
    }
}

/// Collect neighbor (label_id, node_id) pairs from CSR. A `Both` read
/// returns each physical edge once, a self-loop included.
pub(super) fn collect_neighbors(
    csr: &CsrIndex,
    node: u32,
    label_filter: Option<&str>,
    direction: Direction,
    collection_filter: CollectionFilter,
) -> Vec<(u32, u32)> {
    collect_oriented_neighbors(csr, node, label_filter, direction, collection_filter)
        .into_iter()
        .map(|n| (n.label, n.other))
        .collect()
}

/// [`collect_neighbors`] with each edge's orientation, collection, and edge ID.
pub(super) fn collect_oriented_neighbors(
    csr: &CsrIndex,
    node: u32,
    label_filter: Option<&str>,
    direction: Direction,
    collection_filter: CollectionFilter,
) -> Vec<OrientedNeighbor> {
    let mut neighbors = Vec::new();
    if collection_filter == CollectionFilter::Empty {
        return neighbors;
    }
    let keep = |lid: u32| label_filter.is_none() || csr_label_matches(csr, lid, label_filter);
    let edges = |outgoing: bool| -> Vec<(u32, u32, u32, u32)> {
        match (collection_filter, outgoing) {
            (CollectionFilter::Only(cid), true) => csr
                .iter_out_edges_raw_in_with_id(node, cid)
                .map(|(lid, other, eid)| (lid, other, cid, eid))
                .collect(),
            (CollectionFilter::Only(cid), false) => csr
                .iter_in_edges_raw_in_with_id(node, cid)
                .map(|(lid, other, eid)| (lid, other, cid, eid))
                .collect(),
            (_, true) => csr.iter_out_edges_raw_with_collection_and_id(node),
            (_, false) => csr.iter_in_edges_raw_with_collection_and_id(node),
        }
    };
    if matches!(direction, Direction::Out | Direction::Both) {
        for (label, other, collection, edge_id) in edges(true) {
            if keep(label) {
                neighbors.push(OrientedNeighbor {
                    label,
                    other,
                    outgoing: true,
                    collection,
                    edge_id,
                });
            }
        }
    }
    if matches!(direction, Direction::In | Direction::Both) {
        for (label, other, collection, edge_id) in edges(false) {
            if keep(label) && direction.in_pass_keeps(&other, &node) {
                neighbors.push(OrientedNeighbor {
                    label,
                    other,
                    outgoing: false,
                    collection,
                    edge_id,
                });
            }
        }
    }
    neighbors
}

fn csr_label_matches(csr: &CsrIndex, label_id: u32, filter: Option<&str>) -> bool {
    match filter {
        None => true,
        Some(f) => csr.label_name(label_id) == f,
    }
}
