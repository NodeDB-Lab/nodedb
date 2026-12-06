// SPDX-License-Identifier: BUSL-1.1

//! Wave-batched Dijkstra fallback for [`super::shortest_path::cross_core_shortest_path`]
//! when any traversed edge carries a non-unit weight (`weight != 1.0`).

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};

use crate::control::state::SharedState;
use crate::engine::graph::edge_store::Direction;
use crate::engine::graph::traversal_options::GraphTraversalOptions;
use crate::types::{DatabaseId, TenantId, TxnId};
use nodedb_physical::physical_plan::GraphReadScope;
use nodedb_types::filter::MetadataFilter;

use super::hop::{NeighborHopParams, execute_neighbor_hop};
use super::shard_reads::ShardReadLog;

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

/// Inputs for [`weighted_cross_core_shortest_path`].
pub(super) struct WeightedPathSearch<'a> {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub collection: Option<&'a str>,
    pub src: &'a str,
    pub dst: &'a str,
    pub edge_labels: &'a [String],
    pub max_depth: usize,
    pub cap: usize,
    pub whole: &'a GraphTraversalOptions,
    pub linearizable: bool,
    pub edge_predicate: &'a [MetadataFilter],
    pub txn_id: Option<TxnId>,
    pub read_scope: GraphReadScope,
}

/// Wave-batched Dijkstra over all topologies, matching `CsrIndex`'s bounded
/// weighted shortest-path semantics.
pub(super) async fn weighted_cross_core_shortest_path(
    shared: &SharedState,
    search: WeightedPathSearch<'_>,
    reads: &mut ShardReadLog,
) -> crate::Result<Vec<String>> {
    let mut arena: Vec<ArenaNode> = vec![ArenaNode {
        name: search.src.to_string(),
        parent: None,
    }];
    let mut min_hops: HashMap<String, usize> = HashMap::new();
    let mut visited_count = 0usize;
    let mut heap: BinaryHeap<Reverse<(OrdF64, usize, String, usize)>> = BinaryHeap::new();
    heap.push(Reverse((
        OrdF64(0.0),
        0usize,
        search.src.to_string(),
        0usize,
    )));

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
                if visited_count > search.cap {
                    return Ok(Vec::new());
                }
            }
            min_hops.insert(name.clone(), hops);
            if name == search.dst {
                return Ok(reconstruct_arena(&arena, arena_idx));
            }
            if hops < search.max_depth {
                wave.push((dist, hops, name, arena_idx));
            }
        }
        if wave.is_empty() {
            continue;
        }

        let frontier: Vec<String> = wave.iter().map(|(_, _, name, _)| name.clone()).collect();
        let hop = execute_neighbor_hop(
            shared,
            search.tenant_id,
            search.database_id,
            NeighborHopParams {
                collection: search.collection,
                frontier: &frontier,
                edge_labels: search.edge_labels,
                direction: Direction::Out,
                options: search.whole,
                discovered_so_far: visited_count,
                linearizable: search.linearizable,
                edge_predicate: search.edge_predicate,
                with_properties: false,
                with_weights: true,
                txn_id: search.txn_id,
                read_scope: search.read_scope,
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

    Ok(Vec::new())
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
    fn arena_reconstruct_walks_parent_chain() {
        let arena = vec![
            ArenaNode {
                name: "a".to_string(),
                parent: None,
            },
            ArenaNode {
                name: "b".to_string(),
                parent: Some(0),
            },
            ArenaNode {
                name: "c".to_string(),
                parent: Some(1),
            },
        ];
        assert_eq!(reconstruct_arena(&arena, 2), vec!["a", "b", "c"]);
    }
}
