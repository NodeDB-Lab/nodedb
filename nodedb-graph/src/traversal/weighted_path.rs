// SPDX-License-Identifier: Apache-2.0

//! Bounded weighted shortest-path search (Dijkstra with Pareto hop tracking).

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::hash::Hash;

#[derive(Debug, Clone, Copy)]
struct OrdF64(f64);

impl PartialEq for OrdF64 {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for OrdF64 {}

impl PartialOrd for OrdF64 {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdF64 {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        nodedb_types::numeric_cmp::cmp_f64(self.0, other.0)
    }
}

struct ArenaNode<N> {
    node: N,
    parent: Option<usize>,
}

/// Minimum-weight path from `src` to `dst` within `max_depth` hops, visiting at
/// most `max_visited` distinct nodes. Parallel edges between `(u, v)` collapse
/// to their minimum weight; negative or non-finite weights are skipped.
pub(crate) fn weighted_shortest_path<N, E, K>(
    src: N,
    dst: N,
    max_depth: usize,
    max_visited: usize,
    mut name_of: K,
    mut expand: E,
) -> Option<Vec<String>>
where
    N: Eq + Hash + Clone,
    K: FnMut(&N) -> String,
    E: FnMut(&N) -> Vec<(N, String, f64)>,
{
    if src == dst {
        return Some(vec![name_of(&src)]);
    }
    if max_depth == 0 || max_visited == 0 {
        return None;
    }

    let mut arena: Vec<ArenaNode<N>> = vec![ArenaNode {
        node: src.clone(),
        parent: None,
    }];
    let mut min_hops: HashMap<N, usize> = HashMap::new();
    let mut visited_count = 0usize;
    let mut heap: BinaryHeap<Reverse<(OrdF64, usize, String, usize)>> = BinaryHeap::new();
    let src_name = name_of(&src);
    heap.push(Reverse((OrdF64(0.0), 0usize, src_name, 0usize)));

    while let Some(Reverse((OrdF64(dist), hops, _name, arena_idx))) = heap.pop() {
        let node = arena[arena_idx].node.clone();
        let prev_hops = min_hops.get(&node).copied().unwrap_or(usize::MAX);
        if hops >= prev_hops {
            continue;
        }
        if prev_hops == usize::MAX {
            visited_count += 1;
            if visited_count > max_visited {
                break;
            }
        }
        min_hops.insert(node.clone(), hops);

        if node == dst {
            let mut path = Vec::new();
            let mut cur = Some(arena_idx);
            while let Some(idx) = cur {
                path.push(name_of(&arena[idx].node));
                cur = arena[idx].parent;
            }
            path.reverse();
            return Some(path);
        }
        if hops >= max_depth {
            continue;
        }

        let mut best_neighbors: HashMap<N, (String, f64)> = HashMap::new();
        for (next, next_name, w) in expand(&node) {
            if !w.is_finite() || w < 0.0 {
                continue;
            }
            best_neighbors
                .entry(next)
                .and_modify(|(_, cur)| {
                    if w < *cur {
                        *cur = w;
                    }
                })
                .or_insert((next_name, w));
        }

        let mut relaxed: Vec<(N, String, f64)> = best_neighbors
            .into_iter()
            .map(|(n, (nm, w))| (n, nm, w))
            .collect();
        relaxed.sort_by(|a, b| a.1.cmp(&b.1));

        for (next, next_name, w) in relaxed {
            let next_hops = hops + 1;
            if next_hops >= min_hops.get(&next).copied().unwrap_or(usize::MAX) {
                continue;
            }
            let next_dist = dist + w;
            let next_idx = arena.len();
            arena.push(ArenaNode {
                node: next,
                parent: Some(arena_idx),
            });
            heap.push(Reverse((OrdF64(next_dist), next_hops, next_name, next_idx)));
        }
    }

    None
}
