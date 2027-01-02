// SPDX-License-Identifier: BUSL-1.1

//! GraphRAG fusion handler: vector search, graph expansion, RRF scoring.
//!
//! Pipeline:
//! 1. Vector engine returns top-K semantically similar rows.
//! 2. Their surrogates seed graph expansion directly — the two engines meet on
//!    global identity, so nothing is translated between the hops.
//! 3. Graph-expanded result set is scored by hop distance.
//! 4. RRF fuses vector_score and graph_score into unified ranking.
//! 5. Final top-N results are materialized.
//!
//! Expansion is bounded by a per-query memory budget derived from the node
//! count. If the budget is exceeded, expansion stops early and results are
//! marked as truncated.

use std::collections::HashMap;

use nodedb_types::Surrogate;
use nodedb_vector::SearchResult;
use tracing::{debug, warn};

use super::graph_expansion::{GraphExpansionParams, GraphSeeds};
use super::rag_key::RagKey;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec::{
    GraphRagMetadata, GraphRagResponse, GraphRagResult, encode,
};
use crate::data::executor::task::ExecutionTask;
use crate::engine::graph::edge_store::Direction;
use crate::query::fusion::{FusedResult, RankedResult, reciprocal_rank_fusion_weighted};
use crate::types::TenantId;
use nodedb_physical::physical_plan::GraphReadScope;

/// Result of a successful vector search.
///
/// - `Vec<SearchResult>` is the raw HNSW output, for reporting candidate counts.
/// - `HashMap` maps each hit's [`RagKey`] to `(rank, distance)`. That key is
///   what RRF fuses on. The response renders it after fusion.
/// - `Vec<Surrogate>` is the same hits in the identity currency, ready to seed
///   graph expansion with no translation.
type VectorNodeScores = (
    Vec<SearchResult>,
    HashMap<RagKey, (usize, f32)>,
    Vec<Surrogate>,
);

/// Parameters for `build_rag_response` and [`rag_response_body`].
pub(crate) struct RagResponseParams<'a> {
    pub fused: &'a [FusedResult<RagKey>],
    pub vector_scores: &'a HashMap<RagKey, (usize, f32)>,
    pub hop_distances: &'a HashMap<String, usize>,
    pub vector_candidate_count: usize,
    pub graph_expanded_count: usize,
    pub bfs_truncated: bool,
    /// Expanded nodes with no surrogate — see
    /// [`GraphRagMetadata::graph_unaddressable`].
    pub graph_unaddressable: usize,
    pub op_name: &'a str,
}

/// Bundled arguments for [`CoreLoop::execute_graph_rag_fusion`].
pub(in crate::data::executor) struct GraphRagFusionParams<'a> {
    pub tenant_id: u64,
    pub collection: &'a str,
    pub query_vector: &'a [f32],
    pub vector_top_k: usize,
    pub edge_label: &'a Option<String>,
    pub direction: Direction,
    pub expansion_depth: usize,
    pub final_top_k: usize,
    pub rrf_k: (f64, f64),
    pub vector_field: &'a str,
    pub max_visited: usize,
    /// The bitemporal cut the graph expansion walks.
    pub scope: &'a GraphReadScope,
}

/// The vector leg of a fusion, and the cut whose graph names its hits.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct VectorLeg<'a> {
    pub tenant_id: u64,
    pub collection: &'a str,
    pub query_vector: &'a [f32],
    pub vector_top_k: usize,
    pub vector_field: &'a str,
    /// A hit keys by the graph node its surrogate names at this cut.
    pub scope: &'a GraphReadScope,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_graph_rag_fusion(
        &self,
        task: &ExecutionTask,
        params: GraphRagFusionParams<'_>,
    ) -> Response {
        let GraphRagFusionParams {
            tenant_id,
            collection,
            query_vector,
            vector_top_k,
            edge_label,
            direction,
            expansion_depth,
            final_top_k,
            rrf_k,
            vector_field,
            max_visited,
            scope,
        } = params;
        debug!(
            core = self.core_id,
            %collection,
            vector_top_k,
            expansion_depth,
            final_top_k,
            "graph rag fusion"
        );
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }

        let (vector_results, vector_scores, seeds) = match self.vector_search_to_node_scores(
            task,
            VectorLeg {
                tenant_id,
                collection,
                query_vector,
                vector_top_k,
                vector_field,
                scope,
            },
        ) {
            Ok(r) => r,
            Err(resp) => return resp,
        };

        let expansion = match self.expand_graph(GraphExpansionParams {
            database_id: task.request.database_id.as_u64(),
            tid: tenant_id,
            seeds: GraphSeeds::Surrogates(&seeds),
            label_filter: edge_label.as_deref().as_slice(),
            direction,
            max_depth: expansion_depth,
            max_visited,
            collection,
            scope,
            overlay: self.live_overlay(task, scope),
        }) {
            Ok(expansion) => expansion,
            Err(e) => return self.response_error(task, e),
        };
        let (hop_distances, bfs_truncated, unaddressable) = (
            expansion.distances,
            expansion.truncated,
            expansion.unaddressable,
        );

        let (vector_k, graph_k) = rrf_k;
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }

        let vector_list = vector_ranked_list(&vector_scores);

        let graph_expanded_count = hop_distances.len();
        let graph_list = graph_nodes_to_ranked_results(&hop_distances);

        let fused = reciprocal_rank_fusion_weighted(
            &[vector_list, graph_list],
            &[vector_k, graph_k],
            final_top_k,
        );

        self.build_rag_response(
            task,
            RagResponseParams {
                fused: &fused,
                vector_scores: &vector_scores,
                hop_distances: &hop_distances,
                vector_candidate_count: vector_results.len(),
                graph_expanded_count,
                bfs_truncated,
                graph_unaddressable: unaddressable,
                op_name: "graph rag fusion",
            },
        )
    }

    /// Look up the HNSW index for `collection` and run the search.
    ///
    /// Returns the raw hits, their reporting keys, and their surrogates — see
    /// [`VectorNodeScores`]. `Err(response)` when the index is missing or the
    /// search returned no candidates; the caller forwards it directly.
    pub(in crate::data::executor) fn vector_search_to_node_scores(
        &self,
        task: &ExecutionTask,
        leg: VectorLeg<'_>,
    ) -> Result<VectorNodeScores, Response> {
        let hits = self.vector_leg_hits(task, &leg)?;
        let VectorLeg {
            tenant_id,
            collection,
            scope,
            ..
        } = leg;
        let database_id = task.request.database_id.as_u64();
        if hits.is_empty() {
            return Ok((Vec::new(), HashMap::new(), Vec::new()));
        }

        // Each hit is carried in two forms. The surrogate is the identity the
        // graph leg seeds from directly — no name is minted to seed a walk that
        // would only hash it straight back to the same node.
        //
        // The fusion key is resolved once per hit: the graph node name when
        // the surrogate is bound to one, otherwise the surrogate itself. The
        // text leg keys by the same rule, so the two legs meet on one key.
        let csr = match self.csr_view(database_id, tenant_id, Some(collection), scope) {
            Ok(csr) => csr,
            Err(e) => return Err(self.response_error(task, e)),
        };
        let overlay = self.live_overlay(task, scope);
        let coll_key = (
            task.request.database_id,
            TenantId::new(tenant_id),
            collection.to_string(),
        );
        let mut vector_scores: HashMap<RagKey, (usize, f32)> = HashMap::new();
        let mut seeds: Vec<Surrogate> = Vec::with_capacity(hits.len());
        let mut vector_results: Vec<SearchResult> = Vec::with_capacity(hits.len());
        for (rank, (result, surrogate)) in hits.into_iter().enumerate() {
            if let Some(s) = surrogate {
                seeds.push(s);
            }
            let key = match surrogate {
                Some(s) => {
                    let name = overlay
                        .and_then(|ov| ov.node_id_for_surrogate(&coll_key, s))
                        .or_else(|| csr.and_then(|c| c.node_id_for_surrogate(collection, s)));
                    RagKey::of_hit(name, s)
                }
                // An entry with no surrogate has no cross-engine identity. It
                // ranks in the vector leg under a key that matches nothing else.
                None => RagKey::Unbound(result.id),
            };
            vector_scores.insert(key, (rank, result.distance));
            vector_results.push(result);
        }

        Ok((vector_results, vector_scores, seeds))
    }

    /// Run the vector leg: the HNSW search of `collection`'s index, each hit
    /// paired with its surrogate when the entry carries one, in rank order.
    ///
    /// `Err(response)` when the index is missing (and no transaction overlay
    /// stages the collection) or the query does not fit it. An empty index
    /// yields no hits. The leg ranks the nodes visible at `leg.scope`'s cut,
    /// folding in the issuing transaction's staged writes when the cut admits
    /// them.
    pub(in crate::data::executor) fn vector_leg_hits(
        &self,
        task: &ExecutionTask,
        leg: &VectorLeg<'_>,
    ) -> Result<Vec<(SearchResult, Option<Surrogate>)>, Response> {
        let VectorLeg {
            tenant_id,
            collection,
            query_vector,
            vector_top_k,
            vector_field,
            scope,
        } = *leg;
        let at = scope.pinned_ordinal();
        let database_id = task.request.database_id;
        let db_u64 = database_id.as_u64();
        let tid = TenantId::new(tenant_id);
        let overlay_txn = task.request.txn_id.filter(|_| scope.merges_txn_overlay());
        let coll_key = (database_id, tid, collection.to_string());
        let has_staged = overlay_txn.is_some_and(|txn_id| {
            self.touch_overlay(txn_id);
            self.txn_overlays
                .get(&txn_id)
                .is_some_and(|ov| ov.stages_collection(&coll_key))
        });

        let index_key =
            match self.resolve_vector_index_key(db_u64, tenant_id, collection, vector_field) {
                Ok(key) => key,
                Err(code) => return Err(self.response_error(task, code)),
            };
        let index = self.vector_collections.get(&index_key);
        if index.is_none() && !has_staged {
            return Err(self.response_error(task, ErrorCode::NotFound));
        }
        // An empty vector leg is an empty score set, not an empty response:
        // the other fusion legs still rank, and the envelope keeps its shape.
        // A query of the wrong width fails first, on an empty index too.
        let ef = vector_top_k.saturating_mul(4).max(64);
        let search_k = if has_staged { ef } else { vector_top_k };
        let results = match index {
            Some(index) => match super::vector_search::search_vector_leg(
                index,
                query_vector,
                search_k,
                ef,
                None,
                at,
            ) {
                Ok(results) => results,
                Err(code) => return Err(self.response_error(task, code)),
            },
            None => Vec::new(),
        };
        if let Some(txn_id) = overlay_txn.filter(|_| has_staged) {
            return self.merge_rag_vector_overlay(task, leg, txn_id, index, &results);
        }
        Ok(results
            .into_iter()
            .map(|result| {
                let surrogate = index.and_then(|c| c.get_surrogate(result.id));
                (result, surrogate)
            })
            .collect())
    }

    /// Encode a `GraphRagResponse` from RRF-fused results.
    ///
    /// Shared by both 2-source (`execute_graph_rag_fusion`) and 3-source
    /// (`execute_graph_rag_fusion_triple`) fusion pipelines.
    pub(in crate::data::executor) fn build_rag_response(
        &self,
        task: &ExecutionTask,
        p: RagResponseParams<'_>,
    ) -> Response {
        let response_body = rag_response_body(&p, self.watermark.as_u64());
        match encode(&response_body) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => {
                warn!(core = self.core_id, error = %e, "{} serialization failed", p.op_name);
                self.response_error(task, ErrorCode::from(e))
            }
        }
    }
}

/// The response body of a fusion: each fused row with its vector rank and
/// distance and its hop distance, plus the run's metadata. Shared by the
/// single-core fusions and the cluster coordinator
/// (`control::server::graph_dispatch::rag_fusion`), so both answer alike.
pub(crate) fn rag_response_body(p: &RagResponseParams<'_>, watermark_lsn: u64) -> GraphRagResponse {
    let results: Vec<GraphRagResult> = p
        .fused
        .iter()
        .map(|f| {
            let (vector_rank, vector_distance) = p
                .vector_scores
                .get(&f.document_id)
                .map(|(rank, dist)| (Some(*rank), Some(*dist)))
                .unwrap_or((None, None));
            let (node_id, surrogate, hop_distance) = match &f.document_id {
                RagKey::Node(name) => (name.clone(), None, p.hop_distances.get(name).copied()),
                // The response boundary names this row from the catalog. The
                // decimal stands only for a row the catalog binds no key to.
                RagKey::Row(s) => (s.as_u32().to_string(), Some(s.as_u32()), None),
                RagKey::Unbound(_) => (f.document_id.rendered().into_owned(), None, None),
            };
            GraphRagResult {
                node_id,
                surrogate,
                rrf_score: f.rrf_score,
                vector_rank,
                vector_distance,
                hop_distance,
            }
        })
        .collect();
    GraphRagResponse {
        results,
        metadata: GraphRagMetadata {
            vector_candidates: p.vector_candidate_count,
            graph_expanded: p.graph_expanded_count,
            truncated: p.bfs_truncated,
            graph_unaddressable: p.graph_unaddressable,
            watermark_lsn,
        },
    }
}

/// The vector leg as a ranked list, keyed by each hit's fusion key.
pub(crate) fn vector_ranked_list(
    vector_scores: &HashMap<RagKey, (usize, f32)>,
) -> Vec<RankedResult<RagKey>> {
    vector_scores
        .iter()
        .map(|(node_id, (rank, dist))| RankedResult {
            document_id: node_id.clone(),
            rank: *rank,
            score: *dist,
            source: "vector",
        })
        .collect()
}

/// Sort expanded graph nodes by hop distance and convert to `RankedResult` list.
///
/// A graph node name is the row's client key, so the list keys on
/// [`RagKey::Node`]. `hop_distances` holds every expanded node once, so the
/// list is built from it directly. Used by 2-source GraphRAG, 3-source
/// GraphRAG triple, and the cluster coordinator.
pub(crate) fn graph_nodes_to_ranked_results(
    hop_distances: &HashMap<String, usize>,
) -> Vec<RankedResult<RagKey>> {
    let mut sorted: Vec<(&String, usize)> = hop_distances
        .iter()
        .map(|(node, dist)| (node, *dist))
        .collect();
    sorted.sort_unstable_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(b.0)));

    // Standard competition ranking: nodes at the same hop distance share the
    // same rank (and therefore receive the same graph RRF contribution).
    let mut prev_dist: Option<usize> = None;
    let mut current_rank = 0usize;
    sorted
        .into_iter()
        .enumerate()
        .map(|(idx, (node_id, hop_dist))| {
            if prev_dist != Some(hop_dist) {
                current_rank = idx;
                prev_dist = Some(hop_dist);
            }
            RankedResult {
                document_id: RagKey::Node(node_id.clone()),
                rank: current_rank,
                score: hop_dist as f32,
                source: "graph",
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_nodes_share_rank_within_equal_hop_distance() {
        let mut hops = HashMap::new();
        hops.insert("seed".to_string(), 0);
        hops.insert("b".to_string(), 1);
        hops.insert("a".to_string(), 1);
        hops.insert("c".to_string(), 1);
        hops.insert("far".to_string(), 2);

        let ranked = graph_nodes_to_ranked_results(&hops);
        let ranks: HashMap<&str, usize> = ranked
            .iter()
            .filter_map(|r| match &r.document_id {
                RagKey::Node(name) => Some((name.as_str(), r.rank)),
                RagKey::Row(_) | RagKey::Unbound(_) => None,
            })
            .collect();

        assert_eq!(ranks.get("seed"), Some(&0));
        assert_eq!(ranks.get("a"), Some(&1));
        assert_eq!(ranks.get("b"), Some(&1));
        assert_eq!(ranks.get("c"), Some(&1));
        assert_eq!(ranks.get("far"), Some(&4));
    }
}
