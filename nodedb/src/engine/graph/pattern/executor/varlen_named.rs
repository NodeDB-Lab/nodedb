// SPDX-License-Identifier: BUSL-1.1

//! Name-keyed variable-length path expansion for read-your-own-writes.
//!
//! The durable variable-length BFS in [`super::expansion`] keys its visited set
//! on dense CSR-local ids, so it cannot walk through a node that exists only via
//! a transaction's staged edge (such a node has no durable id). When a MATCH
//! runs inside a transaction with a non-empty [`GraphOverlayDelta`], the
//! `[*min..max]` expansion instead runs here against a NAME-keyed merge of
//! durable CSR adjacency and the staged overlay, so staged edges are traversed,
//! staged tombstones are hidden, and staged-only intermediate nodes participate.
//!
//! This is the variable-length analogue of the fixed-hop merge in
//! [`super::overlay_expand`]; both share the single neighbour-merge helper
//! [`merge_neighbors_named`] so there is exactly one union+tombstone
//! implementation.
//!
//! Beyond the overlay, this module also carries the boundary-continuation
//! machinery used by BOTH the durable and named BFS paths: a frontier node with
//! zero local (merged) out-degree may have its remaining edges homed on another
//! shard, so it is captured as a resume seed rather than silently dropped — the
//! traversal reaches a cross-boundary edge without depending on a result cap
//! firing first.

use std::collections::HashSet;

use super::expansion::{
    self, CollectionFilter, VarLenCaps, VarLenCursor, VarLenExpansion, VarLenPattern,
};
use super::types::{BindingRow, ExecutionState, VarLenResume};
use crate::engine::graph::csr::{CsrIndex, Direction, GraphOverlayDelta};

/// A resolved variable-length destination: a durable node keeps its CSR id (so
/// the caller binds it by id, exactly as the durable path does), while a node
/// reachable only through a staged edge has no durable id and is carried by
/// name (bound by name instead).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum NameOrId {
    /// A durable node whose CSR id is known.
    Id(u32),
    /// A staged-only node that has no durable CSR id.
    Name(String),
}

/// Live BFS state threaded into [`run_bfs_named`]: the accumulated results, the
/// name-keyed visited set, the frontier to expand, and the hop depth to start
/// at. Bundled into one value so the driver stays within the argument budget
/// (the from-scratch and resume entry points differ only in how they build it).
struct NamedBfsSeed {
    results: Vec<(NameOrId, String)>,
    visited: HashSet<String>,
    frontier: Vec<(String, String)>,
    start_depth: usize,
}

/// Name-keyed variable-length expansion from a durable `source`, merging the
/// transaction's staged overlay at every hop.
///
/// `max_hops == 0` is handled by the caller ([`expansion::expand_variable_length`])
/// before dispatch, so `pattern.max_hops >= 1` here.
pub(super) fn expand_named(
    csr: &CsrIndex,
    source: u32,
    pattern: &VarLenPattern<'_>,
    caps: VarLenCaps,
    overlay: &GraphOverlayDelta,
) -> VarLenExpansion {
    let src_name = csr.node_name_raw(source).to_string();

    let mut visited: HashSet<String> = HashSet::new();
    visited.insert(src_name.clone());

    let mut results: Vec<(NameOrId, String)> = Vec::new();
    if pattern.min_hops == 0 {
        let path = if pattern.want_path {
            src_name.clone()
        } else {
            String::new()
        };
        results.push((NameOrId::Id(source), path));
    }

    let seed_path = if pattern.want_path {
        src_name.clone()
    } else {
        String::new()
    };
    let seed = NamedBfsSeed {
        results,
        visited,
        frontier: vec![(src_name, seed_path)],
        start_depth: 1,
    };
    run_bfs_named(csr, seed, pattern, caps, overlay)
}

/// Resume a name-keyed variable-length expansion from a [`VarLenCursor`].
///
/// Each frontier name is resolved against THIS core's durable CSR OR the
/// overlay's staged endpoints: a name owned locally (durably or as a staged
/// endpoint) seeds the BFS, a name owned by neither is skipped. This preserves
/// the same cross-core self-scoping the durable resume path relies on — a
/// resume plan fanned to all cores only resumes on the core that owns the
/// frontier.
pub(super) fn resume_named(
    csr: &CsrIndex,
    cursor: &VarLenCursor,
    pattern: &VarLenPattern<'_>,
    caps: VarLenCaps,
    overlay: &GraphOverlayDelta,
) -> VarLenExpansion {
    let mut visited: HashSet<String> = HashSet::new();
    let mut frontier: Vec<(String, String)> = Vec::with_capacity(cursor.frontier.len());
    for (name, path) in &cursor.frontier {
        let owned =
            csr.node_id_raw(name).is_some() || overlay.staged_endpoint_names().any(|n| n == name);
        if !owned {
            continue;
        }
        if !visited.insert(name.clone()) {
            continue;
        }
        frontier.push((name.clone(), path.clone()));
    }
    let seed = NamedBfsSeed {
        results: Vec::new(),
        visited,
        frontier,
        start_depth: cursor.depth,
    };
    run_bfs_named(csr, seed, pattern, caps, overlay)
}

/// Name-keyed BFS driver, parallel to [`expansion`]'s durable `run_bfs`.
///
/// Kept as a separate driver (rather than genericising the durable BFS) so the
/// hot, heavily-tested durable path is untouched. Destinations are emitted as
/// [`NameOrId`] so a durable neighbour binds by id and a staged-only neighbour
/// binds by name. Frontier nodes with zero merged out-degree are captured in
/// `boundary` for cross-shard continuation instead of being dropped.
fn run_bfs_named(
    csr: &CsrIndex,
    seed: NamedBfsSeed,
    pattern: &VarLenPattern<'_>,
    caps: VarLenCaps,
    overlay: &GraphOverlayDelta,
) -> VarLenExpansion {
    let NamedBfsSeed {
        mut results,
        mut visited,
        mut frontier,
        start_depth,
    } = seed;
    let mut cursor: Option<VarLenCursor> = None;
    let mut boundary: Vec<(String, String, usize)> = Vec::new();

    for depth in start_depth..=pattern.max_hops {
        if frontier.is_empty() {
            break;
        }

        let mut next_frontier: Vec<(String, String)> = Vec::new();

        for (node_name, path) in &frontier {
            let src_id = csr.node_id_raw(node_name);
            let neighbors = merge_neighbors_named(
                csr,
                node_name,
                src_id,
                pattern.label_filter,
                pattern.direction,
                pattern.collection_filter,
                overlay,
            );

            // Zero local merged out-degree: the node's remaining edges (if any)
            // are homed elsewhere. Capture it so the traversal can continue on
            // the owning shard instead of dropping the partial match.
            if neighbors.is_empty() {
                boundary.push((node_name.clone(), path.clone(), depth));
                continue;
            }

            for (_label, dst_name) in neighbors {
                if !visited.insert(dst_name.clone()) {
                    continue;
                }

                let new_path = if pattern.want_path {
                    format!("{path}->{dst_name}")
                } else {
                    String::new()
                };

                if depth >= pattern.min_hops {
                    let bound = match csr.node_id_raw(&dst_name) {
                        Some(id) => NameOrId::Id(id),
                        None => NameOrId::Name(dst_name.clone()),
                    };
                    results.push((bound, new_path.clone()));
                }

                if depth < pattern.max_hops {
                    next_frontier.push((dst_name, new_path));
                }
            }
        }

        let cap_hit = results.len() >= caps.max_results || next_frontier.len() >= caps.max_frontier;
        if cap_hit {
            if depth < pattern.max_hops && !next_frontier.is_empty() {
                // The named frontier is already keyed by global node name, so no
                // id→name conversion is needed (unlike the durable path).
                cursor = Some(VarLenCursor {
                    frontier: next_frontier,
                    depth: depth + 1,
                });
            }
            break;
        }

        frontier = next_frontier;
    }

    VarLenExpansion {
        results: Vec::new(),
        named_results: results,
        cursor,
        boundary,
    }
}

/// Merge a source node's durable CSR neighbours with the transaction's staged
/// edges for one hop, as `(label_name, neighbour_name)` pairs.
///
/// Durable neighbours whose backing edge is staged-tombstoned are dropped.
/// Staged edges matching the direction and label are added. A staged edge
/// joins unless the durable list of the same orientation already holds it,
/// so a staged reverse edge stays a second physical edge. `src_id` is `Some`
/// for a durable source (its CSR adjacency is walked) and `None` for a
/// staged-only source (only its staged edges exist). Out- and in-edges are
/// collected under a single direction each so the tombstone lookup always
/// knows the edge's orientation, even for a `Both` triple. The incoming pass
/// of a `Both` triple skips a self-loop, so each physical edge appears once.
///
/// This is the single neighbour-merge implementation shared by the fixed-hop
/// path ([`super::overlay_expand`]) and the variable-length path here.
pub(super) fn merge_neighbors_named(
    csr: &CsrIndex,
    src_name: &str,
    src_id: Option<u32>,
    label_filter: Option<&str>,
    direction: Direction,
    collection_filter: CollectionFilter,
    overlay: &GraphOverlayDelta,
) -> Vec<(String, String)> {
    merge_neighbors_oriented(
        csr,
        src_name,
        src_id,
        label_filter,
        direction,
        collection_filter,
        overlay,
    )
    .into_iter()
    .map(|n| (n.label, n.other))
    .collect()
}

/// One crossed edge of a name-keyed hop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NamedNeighbor {
    pub label: String,
    /// The node at the edge's other end.
    pub other: String,
    /// Parallel-edge identifier (`""` for default simple edges).
    pub edge_id: String,
    /// `true` when the expanded node is the edge's source, `false` when it
    /// is the destination.
    pub outgoing: bool,
    /// The collection the durable edge is stored under. `None` for an edge
    /// only the transaction's staged overlay holds.
    pub collection: Option<String>,
}

/// [`merge_neighbors_named`] with each edge's orientation, parallel edge id, and,
/// for a durable edge, its collection.
pub(super) fn merge_neighbors_oriented(
    csr: &CsrIndex,
    src_name: &str,
    src_id: Option<u32>,
    label_filter: Option<&str>,
    direction: Direction,
    collection_filter: CollectionFilter,
    overlay: &GraphOverlayDelta,
) -> Vec<NamedNeighbor> {
    let want_out = matches!(direction, Direction::Out | Direction::Both);
    let want_in = matches!(direction, Direction::In | Direction::Both);
    let durable_of = |pass: Direction| match src_id {
        Some(id) => durable_named(
            csr,
            id,
            label_filter,
            pass,
            collection_filter,
            src_name,
            overlay,
        ),
        None => Vec::new(),
    };

    let durable_out = if want_out {
        durable_of(Direction::Out)
    } else {
        Vec::new()
    };
    let mut durable_in = if want_in {
        durable_of(Direction::In)
    } else {
        Vec::new()
    };
    durable_in.retain(|n| direction.in_pass_keeps(n.other.as_str(), src_name));

    let has = |rows: &[NamedNeighbor], label: &str, other: &str, eid: &str| {
        rows.iter().any(|n| {
            n.label.as_str() == label && n.other.as_str() == other && n.edge_id.as_str() == eid
        })
    };
    let staged_edge = |label: &str, other: &str, eid: &str, outgoing: bool| NamedNeighbor {
        label: label.to_string(),
        other: other.to_string(),
        edge_id: eid.to_string(),
        outgoing,
        collection: None,
    };
    let mut staged: Vec<NamedNeighbor> = Vec::new();
    if want_out {
        for (label, dst, eid, _) in overlay.out_neighbors_with_id(src_name, label_filter.as_slice())
        {
            if !has(&durable_out, label, dst, eid) {
                staged.push(staged_edge(label, dst, eid, true));
            }
        }
    }
    if want_in {
        for (label, src, eid, _) in overlay.in_neighbors_with_id(src_name, label_filter.as_slice())
        {
            if direction.in_pass_keeps(src, src_name) && !has(&durable_in, label, src, eid) {
                staged.push(staged_edge(label, src, eid, false));
            }
        }
    }

    let mut out = durable_out;
    out.extend(durable_in);
    out.extend(staged);
    out
}

/// Durable CSR neighbours of `id` in one direction, with any
/// staged-tombstoned edge removed. Split out from [`merge_neighbors_named`]
/// so out- and in-edges are each collected under a single known direction,
/// keeping the tombstone lookup's `(src, label, dst, edge_id)` orientation
/// unambiguous.
fn durable_named(
    csr: &CsrIndex,
    id: u32,
    label_filter: Option<&str>,
    dir: Direction,
    collection_filter: CollectionFilter,
    src_name: &str,
    overlay: &GraphOverlayDelta,
) -> Vec<NamedNeighbor> {
    let mut v = Vec::new();
    for neighbor in
        expansion::collect_oriented_neighbors(csr, id, label_filter, dir, collection_filter)
    {
        let label = csr.label_name(neighbor.label).to_string();
        let other = csr.node_name_raw(neighbor.other).to_string();
        let edge_id = csr.edge_id_name(neighbor.edge_id).to_string();
        let tombstoned = if neighbor.outgoing {
            overlay.is_edge_tombstoned(src_name, &label, &other, &edge_id)
        } else {
            overlay.is_edge_tombstoned(&other, &label, src_name, &edge_id)
        };
        if !tombstoned {
            v.push(NamedNeighbor {
                label,
                other,
                edge_id,
                outgoing: neighbor.outgoing,
                collection: csr.collection_name(neighbor.collection).map(str::to_string),
            });
        }
    }
    v
}

/// Record a [`VarLenResume`] for each boundary node homed on a remote shard.
///
/// `boundary` entries are `(node_name, path_so_far, resume_depth)` produced by
/// either BFS driver for frontier nodes with zero local merged out-degree.
/// Emission is gated on `state.is_remote_node`: in a true single-node
/// deployment the predicate is `None`, so nothing is emitted and behaviour is
/// unchanged; in cluster mode only nodes the predicate marks remote are shipped
/// (mirroring the fixed-hop `UnresolvedExpansion` gating). `source_row` is the
/// binding row to re-seed the resumed rows with, already carrying this
/// expansion's source binding.
pub(super) fn record_boundary_resumes(
    state: &mut ExecutionState,
    triple_idx: usize,
    source_row: &BindingRow,
    boundary: &[(String, String, usize)],
) {
    let Some(pred) = state.is_remote_node else {
        return;
    };
    for (name, path, depth) in boundary {
        if pred(name) {
            state.record_truncation(VarLenResume {
                triple_idx,
                source_row: source_row.clone(),
                frontier: vec![(name.clone(), path.clone())],
                depth: *depth,
            });
        }
    }
}
