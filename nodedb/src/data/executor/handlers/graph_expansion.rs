// SPDX-License-Identifier: BUSL-1.1

//! Graph expansion for cross-engine fusion, in the surrogate domain.
//!
//! Fusion legs meet on identity, and every engine's identity is the global
//! `Surrogate`. The expansion therefore runs surrogate-in / surrogate-out:
//! vector and FTS hits seed it directly, and the walk itself never touches the
//! node-name table. Names are resolved exactly once, at the end, over the
//! reached set — the rows that can actually appear in a response — instead of
//! once per visited node and once per traversed edge.
//!
//! A query that names its own seed node (`... GRAPH SEED 'alice'`) enters
//! through [`GraphSeeds::Names`], which resolves those names to surrogates once
//! and then joins the same path.

use std::collections::{HashMap, HashSet};

use nodedb_graph::{SurrogateBfsParams, SurrogateHops};
use nodedb_physical::physical_plan::GraphReadScope;
use nodedb_types::Surrogate;
use tracing::warn;

use super::graph::graph_txn_merge::{StagedHopScope, merge_graph_txn_overlay_neighbors};
use super::transaction::overlay::{GraphCollKey, GraphTxnOverlay};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::graph::edge_store::Direction;
use crate::types::{DatabaseId, TenantId};

/// Where an expansion starts.
pub(in crate::data::executor) enum GraphSeeds<'a> {
    /// Seeds that already carry global identity — vector or FTS hits. No
    /// translation happens at all on this path.
    Surrogates(&'a [Surrogate]),
    /// Seeds named by the query itself. Resolved to surrogates once, here.
    Names(&'a [&'a str]),
}

/// Bundled arguments for [`CoreLoop::expand_graph`].
pub(in crate::data::executor) struct GraphExpansionParams<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub seeds: GraphSeeds<'a>,
    /// Edge labels to expand over. Empty keeps every edge. Otherwise an edge
    /// whose label is any listed label passes.
    pub label_filter: &'a [&'a str],
    pub direction: Direction,
    pub max_depth: usize,
    pub max_visited: usize,
    pub collection: &'a str,
    /// The bitemporal cut the expansion walks. A historical cut walks the
    /// collection's CSR at it, which the dispatcher prepared.
    pub scope: &'a GraphReadScope,
    /// Active transaction's staged graph writes, when `scope` merges overlays.
    pub overlay: Option<&'a GraphTxnOverlay>,
}

/// Reached nodes, in both currencies.
///
/// `reached` is the surrogate-bound subset with hop distances — the form that
/// fuses with another engine's candidates on the storage key. `distances`
/// holds every reached node resolved by name, for ranking by name and for the
/// response. Both come from a single pass at the end.
pub(in crate::data::executor) struct GraphExpansion {
    pub distances: HashMap<String, usize>,
    /// `(surrogate, hop distance)` for each reached node that carries a
    /// surrogate. Nodes counted in `unaddressable` are absent here.
    pub reached: Vec<(Surrogate, usize)>,
    pub truncated: bool,
    /// Reached nodes that carry no surrogate, so they are traversed *through*
    /// but can never intersect another engine's candidates. Carried to the
    /// response rather than only logged: a caller comparing a graph-expanded
    /// answer against a vector-only one otherwise sees a smaller graph with no
    /// indication that part of it was unaddressable.
    pub unaddressable: usize,
}

impl CoreLoop {
    /// Expand the graph from `seeds` within one collection.
    ///
    /// Replaces the former name-keyed BFS: that one allocated a `String` per
    /// visited node *and* per traversed edge, on top of translating every
    /// vector hit's surrogate into a name just to look the same node back up.
    pub(in crate::data::executor) fn expand_graph(
        &self,
        params: GraphExpansionParams<'_>,
    ) -> crate::Result<GraphExpansion> {
        let budget_node_limit =
            self.query_tuning.bfs_memory_budget_bytes / self.query_tuning.bfs_bytes_per_node;
        let effective_limit = params.max_visited.min(budget_node_limit);

        if let Some(overlay) = params.overlay {
            let coll_key: GraphCollKey = (
                DatabaseId::new(params.database_id),
                TenantId::new(params.tid),
                params.collection.to_string(),
            );
            if overlay.has_staged_edges(&coll_key) {
                return self.expand_graph_with_overlay(
                    params,
                    overlay,
                    effective_limit,
                    budget_node_limit,
                );
            }
        }

        let GraphExpansionParams {
            database_id,
            tid,
            seeds,
            label_filter,
            direction,
            max_depth,
            max_visited,
            collection,
            scope,
            overlay: _,
        } = params;

        let Some(partition) = self.csr_view(database_id, tid, Some(collection), scope)? else {
            return Ok(GraphExpansion {
                distances: HashMap::new(),
                reached: Vec::new(),
                truncated: false,
                unaddressable: 0,
            });
        };

        // Both seed kinds resolve to CSR-local ids once, here. A name resolves
        // through the node table, which durable storage rebuilds on every open;
        // a surrogate resolves through the surrogate table, which currently does
        // not survive a rebuild (see `expansion_seeds_are_resolvable`). Routing
        // names via surrogates would inherit that gap for no reason.
        let local_seeds: Vec<u32> = match seeds {
            GraphSeeds::Surrogates(s) => s
                .iter()
                .filter_map(|&s| partition.local_id_for_surrogate(collection, s))
                .collect(),
            GraphSeeds::Names(names) => names
                .iter()
                .filter_map(|n| partition.local_id_for_node(n))
                .collect(),
        };

        let hops = partition.traverse_surrogates_in_collection(SurrogateBfsParams {
            seeds: &local_seeds,
            label_filter,
            direction,
            max_depth,
            max_visited: effective_limit,
            collection,
        });

        if hops.truncated {
            warn!(
                core = self.core_id,
                reached = hops.reached.len(),
                limit = effective_limit,
                budget_limit = budget_node_limit,
                max_visited,
                "graph expansion truncated: memory budget or max_visited reached"
            );
        }
        // A node with no surrogate is traversed *through* but cannot be named
        // in a cross-engine answer. Silence here would look like a smaller
        // graph rather than an unaddressable one.
        if hops.unaddressable > 0 {
            warn!(
                core = self.core_id,
                unaddressable = hops.unaddressable,
                %collection,
                "graph expansion reached nodes with no surrogate; they are \
                 traversed but cannot be fused"
            );
        }

        Ok(self.resolve_reached(partition, collection, &hops))
    }

    /// The single name resolution: one lookup per reached node, at the end.
    fn resolve_reached(
        &self,
        partition: &crate::engine::graph::csr::CsrIndex,
        collection: &str,
        hops: &SurrogateHops,
    ) -> GraphExpansion {
        let mut distances = HashMap::with_capacity(hops.distances.len());
        let mut reached = Vec::with_capacity(hops.reached.len() as usize);
        for &(local, depth) in &hops.distances {
            // Local ids come from this partition's own walk, so the name lookup
            // is total; skipping rather than unwrapping keeps a torn index from
            // panicking a core.
            if let Some(name) = partition.node_name_checked(local) {
                distances.insert(name.to_string(), depth);
            }
            // `node_surrogate_raw` yields the ZERO sentinel for an unbound node.
            let raw = partition.node_surrogate_raw(collection, local);
            if raw != 0 {
                reached.push((Surrogate::new(raw), depth));
            }
        }
        GraphExpansion {
            distances,
            reached,
            truncated: hops.truncated,
            unaddressable: hops.unaddressable,
        }
    }

    /// Overlay-aware collection-scoped BFS. Merges staged puts and tombstones
    /// over durable CSR edges and admits each level in node-name order so
    /// single-core and cluster walks match.
    fn expand_graph_with_overlay(
        &self,
        params: GraphExpansionParams<'_>,
        overlay: &GraphTxnOverlay,
        effective_limit: usize,
        budget_node_limit: usize,
    ) -> crate::Result<GraphExpansion> {
        overlay.check_healthy()?;
        let GraphExpansionParams {
            database_id,
            tid,
            seeds,
            label_filter,
            direction,
            max_depth,
            max_visited,
            collection,
            scope,
            overlay: _,
        } = params;
        let db_id = DatabaseId::new(database_id);
        let tenant_id = TenantId::new(tid);
        let coll_key: GraphCollKey = (db_id, tenant_id, collection.to_string());
        let partition = self.csr_view(database_id, tid, Some(collection), scope)?;
        let knows_collection = partition.is_some_and(|p| p.collection_id(collection).is_some())
            || overlay.has_live_edges(&coll_key);
        if !knows_collection {
            return Ok(GraphExpansion {
                distances: HashMap::new(),
                reached: Vec::new(),
                truncated: false,
                unaddressable: 0,
            });
        }

        let mut seed_names: Vec<String> = Vec::new();
        match seeds {
            GraphSeeds::Surrogates(surrogates) => {
                for &s in surrogates {
                    let name = overlay
                        .node_id_for_surrogate(&coll_key, s)
                        .or_else(|| partition.and_then(|p| p.node_id_for_surrogate(collection, s)));
                    if let Some(name) = name {
                        seed_names.push(name.to_string());
                    }
                }
            }
            GraphSeeds::Names(names) => {
                for &n in names {
                    let known = partition.is_some_and(|p| p.contains_node(n))
                        || overlay.node_surrogate(&coll_key, n).is_some()
                        || !overlay.edges_for_src(&coll_key, n)?.is_empty()
                        || !overlay.edges_for_dst(&coll_key, n)?.is_empty();
                    if known {
                        seed_names.push(n.to_string());
                    }
                }
            }
        }
        seed_names.sort();
        seed_names.dedup();

        let mut visited: HashSet<String> = HashSet::with_capacity(effective_limit.min(1024));
        let mut distances: HashMap<String, usize> = HashMap::new();
        let mut frontier: Vec<String> = Vec::with_capacity(seed_names.len());
        for name in seed_names {
            if visited.insert(name.clone()) {
                distances.insert(name.clone(), 0);
                frontier.push(name);
            }
        }

        let hop_scope = StagedHopScope {
            database_id: db_id,
            tenant: tenant_id,
            collection: Some(collection),
            edge_labels: label_filter,
        };
        let mut truncated = false;
        'walk: for depth in 0..max_depth {
            if frontier.is_empty() {
                break;
            }
            let mut candidates: Vec<String> = Vec::new();
            let mut offered: HashSet<String> = HashSet::new();
            for node in &frontier {
                let neighbors = merge_graph_txn_overlay_neighbors(
                    overlay,
                    &hop_scope,
                    node,
                    direction,
                    |pass| {
                        partition
                            .map(|p| {
                                p.neighbors_in_collection_with_ids(
                                    node,
                                    label_filter,
                                    pass,
                                    collection,
                                )
                            })
                            .unwrap_or_default()
                    },
                )?;
                for (_, other, _) in neighbors {
                    if !visited.contains(&other) && offered.insert(other.clone()) {
                        candidates.push(other);
                    }
                }
            }
            candidates.sort();
            let mut next: Vec<String> = Vec::with_capacity(candidates.len());
            for other in candidates {
                if visited.len() >= effective_limit {
                    truncated = true;
                    break 'walk;
                }
                visited.insert(other.clone());
                distances.insert(other.clone(), depth + 1);
                next.push(other);
            }
            frontier = next;
        }

        let mut reached: Vec<(Surrogate, usize)> = Vec::with_capacity(distances.len());
        let mut unaddressable: usize = 0;
        for (name, &depth) in &distances {
            let surrogate = overlay.node_surrogate(&coll_key, name).or_else(|| {
                partition.and_then(|p| {
                    let local = p.local_id_for_node(name)?;
                    let raw = p.node_surrogate_raw(collection, local);
                    (raw != 0).then(|| Surrogate::new(raw))
                })
            });
            match surrogate {
                Some(s) => reached.push((s, depth)),
                None => unaddressable += 1,
            }
        }

        if truncated {
            warn!(
                core = self.core_id,
                reached = reached.len(),
                limit = effective_limit,
                budget_limit = budget_node_limit,
                max_visited,
                "graph expansion truncated: memory budget or max_visited reached"
            );
        }
        if unaddressable > 0 {
            warn!(
                core = self.core_id,
                unaddressable,
                %collection,
                "graph expansion reached nodes with no surrogate; they are \
                 traversed but cannot be fused"
            );
        }

        Ok(GraphExpansion {
            distances,
            reached,
            truncated,
            unaddressable,
        })
    }
}
