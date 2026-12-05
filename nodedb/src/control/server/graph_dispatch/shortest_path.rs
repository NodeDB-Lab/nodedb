// SPDX-License-Identifier: BUSL-1.1

//! `cross_core_shortest_path` — wave-batched Dijkstra over every topology
//! (single core, single-node multi-core, clustered), matching `CsrIndex`'s
//! bounded weighted shortest-path semantics.
//!
//! Each wave pops all unvisited heap states tied at the minimum `(dist, hops)`
//! and expands their frontier nodes in one batched
//! [`super::hop::execute_neighbor_hop`] call with `with_weights: true`.
//! Parallel edges between `(u, v)` collapse to their minimum finite
//! non-negative weight, negative or non-finite weights are skipped, and equal
//! `(dist, hops)` states pop in neighbor-name order.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};

use crate::bridge::envelope::Response;
use crate::control::state::SharedState;
use crate::engine::graph::edge_store::Direction;
use crate::engine::graph::traversal_options::GraphTraversalOptions;
use crate::types::{DatabaseId, TenantId, TxnId};

use super::bfs::{walk_visit_cap, whole_hop};
use super::helpers::{encode_path, ok_response};
use super::hop::{NeighborHopParams, execute_neighbor_hop};
use super::presence::{PresenceScope, graph_nodes_present};
use super::shard_reads::ShardReadLog;
use nodedb_physical::physical_plan::GraphReadScope;
use nodedb_types::filter::MetadataFilter;

/// Parameters for [`cross_core_shortest_path`].
pub struct CrossCoreShortestPathParams {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    /// Database-qualified collection whose edges the path walks, or `None` to
    /// walk the edges of every collection, as a single node's Data Plane does
    /// for a path plan with no collection.
    pub collection: Option<String>,
    pub src: String,
    pub dst: String,
    /// Empty keeps every edge. Otherwise an edge with any listed label.
    pub edge_labels: Vec<String>,
    pub max_depth: usize,
    /// The plan's traversal options. The visit cap is
    /// `options.max_visited`, bounded by this node's graph tuning.
    pub options: GraphTraversalOptions,
    /// Each node that expands part of the walk confirms its groups first.
    pub linearizable: bool,
    /// AND-ed edge-property predicate. A path crosses only edges it admits.
    /// Empty admits every edge. Non-empty requires `collection`.
    pub edge_predicate: Vec<MetadataFilter>,
    /// The session's transaction. The path sees its staged edge writes.
    pub txn_id: Option<TxnId>,
    /// The bitemporal cut every hop of the search reads.
    pub read_scope: GraphReadScope,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct OrdF64(f64);

impl Eq for OrdF64 {}

impl PartialOrd for OrdF64 {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdF64 {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

struct ArenaNode {
    name: String,
    parent: Option<usize>,
}

/// Cross-core / cross-shard weighted shortest-path orchestration.
///
/// Returns a JSON array `[src, hop_1, ..., dst]`, `[src]` when `src == dst`,
/// or an empty array when no path is found or either endpoint is absent from
/// the graph.
pub async fn cross_core_shortest_path(
    shared: &SharedState,
    params: CrossCoreShortestPathParams,
) -> crate::Result<Response> {
    let CrossCoreShortestPathParams {
        tenant_id,
        database_id,
        collection,
        src,
        dst,
        edge_labels,
        max_depth,
        options,
        linearizable,
        edge_predicate,
        txn_id,
        read_scope,
    } = params;
    let whole = whole_hop();
    let mut presence_reads = ShardReadLog::new();
    let present = graph_nodes_present(
        shared,
        PresenceScope {
            tenant_id,
            database_id,
            options: &whole,
            linearizable,
            txn_id,
            collection: collection.as_deref(),
            read_scope,
        },
        &[src.clone(), dst.clone()],
        &mut presence_reads,
    )
    .await?;
    presence_reads.publish(tenant_id, database_id, None);
    if !present.contains(&src) || !present.contains(&dst) {
        return Ok(ok_response(encode_path::<String>(&[])?));
    }
    if src == dst {
        return Ok(ok_response(encode_path(&[src])?));
    }
    let cap = walk_visit_cap(shared, &options);
    if max_depth == 0 || cap == 0 {
        return Ok(ok_response(encode_path::<String>(&[])?));
    }

    let mut reads = ShardReadLog::new();
    let mut arena: Vec<ArenaNode> = vec![ArenaNode {
        name: src.clone(),
        parent: None,
    }];
    let mut min_hops: HashMap<String, usize> = HashMap::new();
    let mut visited_count = 0usize;
    let mut heap: BinaryHeap<Reverse<(OrdF64, usize, String, usize)>> = BinaryHeap::new();
    heap.push(Reverse((OrdF64(0.0), 0usize, src, 0usize)));

    let mut path: Vec<String> = Vec::new();
    while let Some(&Reverse((wave_dist, wave_hops, _, _))) = heap.peek() {
        let mut wave: Vec<(f64, usize, String, usize)> = Vec::new();
        while let Some(&Reverse((d, h, _, _))) = heap.peek() {
            if d != wave_dist || h != wave_hops {
                break;
            }
            let Some(Reverse((OrdF64(dist), hops, name, arena_idx))) = heap.pop() else {
                break;
            };
            let prev_hops = min_hops.get(&name).copied().unwrap_or(usize::MAX);
            if hops >= prev_hops {
                continue;
            }
            if prev_hops == usize::MAX {
                visited_count += 1;
                if visited_count > cap {
                    heap.clear();
                    wave.clear();
                    break;
                }
            }
            min_hops.insert(name.clone(), hops);
            if name == dst {
                path = reconstruct_arena(&arena, arena_idx);
                heap.clear();
                wave.clear();
                break;
            }
            if hops < max_depth {
                wave.push((dist, hops, name, arena_idx));
            }
        }
        if !path.is_empty() {
            break;
        }
        if wave.is_empty() {
            continue;
        }

        let frontier: Vec<String> = wave.iter().map(|(_, _, name, _)| name.clone()).collect();
        let hop = execute_neighbor_hop(
            shared,
            tenant_id,
            database_id,
            NeighborHopParams {
                collection: collection.as_deref(),
                frontier: &frontier,
                edge_labels: &edge_labels,
                direction: Direction::Out,
                options: &whole,
                discovered_so_far: visited_count,
                linearizable,
                edge_predicate: &edge_predicate,
                with_properties: false,
                with_weights: true,
                txn_id,
                read_scope,
            },
        )
        .await?;
        reads.merge(hop.reads);

        let mut best_by_src: HashMap<String, BTreeMap<String, f64>> = HashMap::new();
        for row in hop.rows {
            let w = row.edge_weight();
            if !w.is_finite() || w < 0.0 {
                continue;
            }
            best_by_src
                .entry(row.src)
                .or_default()
                .entry(row.node)
                .and_modify(|cur| {
                    if w < *cur {
                        *cur = w;
                    }
                })
                .or_insert(w);
        }

        for (dist, hops, name, arena_idx) in wave {
            let Some(neighbors) = best_by_src.get(&name) else {
                continue;
            };
            let next_hops = hops + 1;
            for (next_name, &w) in neighbors {
                if next_hops >= min_hops.get(next_name).copied().unwrap_or(usize::MAX) {
                    continue;
                }
                let next_idx = arena.len();
                arena.push(ArenaNode {
                    name: next_name.clone(),
                    parent: Some(arena_idx),
                });
                heap.push(Reverse((
                    OrdF64(dist + w),
                    next_hops,
                    next_name.clone(),
                    next_idx,
                )));
            }
        }
    }

    reads.publish(tenant_id, database_id, collection);
    Ok(ok_response(encode_path(&path)?))
}

fn reconstruct_arena(arena: &[ArenaNode], tail_idx: usize) -> Vec<String> {
    let mut path = Vec::new();
    let mut cur = Some(tail_idx);
    while let Some(idx) = cur {
        path.push(arena[idx].name.clone());
        cur = arena[idx].parent;
    }
    path.reverse();
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arena_reconstruction_reverses_parent_chain() {
        let arena = vec![
            ArenaNode {
                name: "a".into(),
                parent: None,
            },
            ArenaNode {
                name: "b".into(),
                parent: Some(0),
            },
            ArenaNode {
                name: "c".into(),
                parent: Some(1),
            },
        ];
        assert_eq!(reconstruct_arena(&arena, 2), vec!["a", "b", "c"]);
    }

    #[test]
    fn heap_orders_lower_weight_then_fewer_hops_then_name() {
        let mut heap: BinaryHeap<Reverse<(OrdF64, usize, String, usize)>> = BinaryHeap::new();
        heap.push(Reverse((OrdF64(5.0), 1, "b".into(), 1)));
        heap.push(Reverse((OrdF64(2.0), 2, "z".into(), 2)));
        heap.push(Reverse((OrdF64(2.0), 1, "a".into(), 3)));
        assert_eq!(heap.pop().unwrap().0.2, "a");
        assert_eq!(heap.pop().unwrap().0.2, "z");
        assert_eq!(heap.pop().unwrap().0.2, "b");
    }
}
