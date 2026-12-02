// SPDX-License-Identifier: BUSL-1.1

//! Three-source hybrid search handler: vector + BM25 text + graph BFS, fused via weighted RRF.
//!
//! Pipeline:
//! 1. Vector search from the HNSW index — top-K by distance.
//! 2. BM25 full-text search from the inverted index — top-K by score.
//! 3. Graph BFS from `graph_seed_id` up to `graph_depth` hops — scored by hop distance.
//! 4. All three ranked lists are fused via `reciprocal_rank_fusion_weighted` with
//!    per-source k-constants `(vector_k, text_k, graph_k)`. Every leg keys on
//!    [`HybridFusionKey`], so a graph node fuses with the vector and text hits
//!    for the same row through its surrogate.
//! 5. Final top-K fused results are materialised with per-source rank diagnostics.

use tracing::debug;

use nodedb_fts::FtsSearchParams;
use nodedb_fts::posting::QueryMode;
use nodedb_types::Surrogate;

use super::hybrid_key::HybridFusionKey;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::graph_expansion::{GraphExpansionParams, GraphSeeds};
use crate::data::executor::handlers::text_rows::{TextRowGate, combine_eligible};
use crate::data::executor::task::ExecutionTask;
use crate::engine::graph::edge_store::Direction;
use crate::query::fusion::{FusedResult, RankedResult, reciprocal_rank_fusion_weighted};

/// Parameters for [`CoreLoop::execute_hybrid_search_triple`].
pub(in crate::data::executor) struct HybridSearchTripleParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    /// Vector column the vector leg searches. Empty names the
    /// collection-level index.
    pub vector_field: &'a str,
    pub query_vector: &'a [f32],
    /// Field index the text leg reads. `None` reads the whole-document index.
    pub text_field: Option<&'a str>,
    pub query_text: &'a str,
    /// Residual WHERE predicates (`Vec<ScanFilter>`), applied to every leg
    /// before fusion.
    pub filters: &'a [u8],
    pub graph_seed_id: &'a str,
    pub graph_depth: usize,
    pub graph_edge_label: Option<&'a str>,
    pub top_k: usize,
    pub ef_search: usize,
    /// Boolean combination of the text leg's query terms.
    pub mode: nodedb_types::text_search::QueryMode,
    pub fuzzy: bool,
    pub rrf_k: (f64, f64, f64),
    pub filter_bitmap: Option<&'a nodedb_types::SurrogateBitmap>,
    pub rls_filters: &'a [u8],
    pub score_alias: Option<&'a str>,
    /// The system time every leg reads at.
    pub system_time: nodedb_types::SystemTimeScope,
}

/// The cut the graph leg of a triple search at `system_time` walks: the
/// live graph, the graph at a pinned cut, or a transaction's snapshot. The
/// Control Plane waits for a cut's marker before the search runs.
pub(in crate::data::executor) fn graph_leg_scope(
    system_time: nodedb_types::SystemTimeScope,
) -> nodedb_physical::physical_plan::GraphReadScope {
    use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};
    use nodedb_types::SystemTimeScope;
    let system = match system_time {
        SystemTimeScope::TxnSnapshot { ordinal, .. } => GraphSystemCut::TxnSnapshot(ordinal),
        SystemTimeScope::AsOf(_) | SystemTimeScope::Pinned { .. } => {
            match system_time.as_of_ordinal() {
                Some(ordinal) => GraphSystemCut::AtOrdinal(ordinal),
                None => GraphSystemCut::Live,
            }
        }
        // `AS OF SYSTEM TIME NULL` is refused before any leg runs.
        SystemTimeScope::Current | SystemTimeScope::AllVersions => GraphSystemCut::Live,
    };
    GraphReadScope {
        system,
        valid_at_ms: None,
        cut_marker: 0,
    }
}

impl CoreLoop {
    /// Execute a three-source hybrid search: vector + BM25 text + graph BFS, fused via RRF.
    ///
    /// `rrf_k` is `(vector_k, text_k, graph_k)`. Lower k → steeper rank discount → more
    /// influence from that source.
    pub(in crate::data::executor) fn execute_hybrid_search_triple(
        &self,
        task: &ExecutionTask,
        params: HybridSearchTripleParams<'_>,
    ) -> Response {
        let HybridSearchTripleParams {
            tid,
            collection,
            vector_field,
            query_vector,
            text_field,
            query_text,
            filters,
            graph_seed_id,
            graph_depth,
            graph_edge_label,
            top_k,
            ef_search,
            mode,
            fuzzy,
            rrf_k,
            filter_bitmap,
            rls_filters,
            score_alias,
            system_time,
        } = params;
        let tenant_id = crate::types::TenantId::new(tid);
        let cut = match super::search_cut::SearchCut::of(system_time) {
            Ok(cut) => cut,
            Err(e) => return self.response_error(task, e),
        };
        let graph_scope = graph_leg_scope(system_time);
        debug!(
            core = self.core_id,
            tid,
            %collection,
            %query_text,
            %graph_seed_id,
            graph_depth,
            top_k,
            "hybrid search triple"
        );

        let _scan_guard = match self.acquire_scan_guard(task, tid, collection) {
            Ok(g) => g,
            Err(resp) => return resp,
        };

        let fetch_k = top_k.saturating_mul(3).max(20);

        // The rows the residual filters and RLS admit restrict every leg
        // before fusion, so the fused top-k counts only admitted rows.
        let eligible = match TextRowGate::new(filters, rls_filters, self.crs_context())
            .and_then(|gate| self.text_eligible_rows(task, tid, collection, &gate, cut))
        {
            Ok(eligible) => combine_eligible(filter_bitmap, eligible),
            Err(e) => return self.response_error(task, e),
        };
        let filter_bitmap = eligible.as_ref();
        let text_index = match self.text_index(task, tid, collection, text_field) {
            Ok(index) => index,
            Err(e) => return self.response_error(task, e),
        };

        // 1. Vector search.
        let index_key = match self.resolve_vector_index_key(
            task.request.database_id.as_u64(),
            tid,
            collection,
            vector_field,
        ) {
            Ok(key) => key,
            Err(e) => return self.response_error(task, e),
        };
        let vector_collection = self.vector_collections.get(&index_key);
        let vector_results = match vector_collection {
            Some(index) => {
                let ef = if ef_search > 0 {
                    ef_search.max(fetch_k)
                } else {
                    fetch_k.saturating_mul(4).max(64)
                };
                match super::vector_search::search_vector_leg(
                    index,
                    query_vector,
                    fetch_k,
                    ef,
                    filter_bitmap,
                    cut.at,
                ) {
                    Ok(results) => results,
                    Err(code) => return self.response_error(task, code),
                }
            }
            None => Vec::new(),
        };

        // 2. BM25 text search over the field's index, restricted to the same
        //    rows, with the transaction's staged rows ranked in.
        let text_results = match self.hybrid_text_leg(
            task,
            tid,
            text_index,
            FtsSearchParams {
                query: query_text,
                top_k: fetch_k,
                fuzzy_enabled: fuzzy,
                mode: QueryMode::from(mode),
                prefilter: filter_bitmap,
            },
            cut,
        ) {
            Ok(results) => results,
            Err(e) => return self.response_error(task, e),
        };

        // 3. Graph BFS from seed node.
        // The seed is named by the query itself, so it resolves to a surrogate
        // once; the walk then runs in the same identity currency as the vector
        // and text legs it will be fused with.
        let expansion = match self.expand_graph(GraphExpansionParams {
            database_id: task.request.database_id.as_u64(),
            tid,
            seeds: GraphSeeds::Names(&[graph_seed_id]),
            label_filter: graph_edge_label.as_slice(),
            direction: Direction::Out,
            max_depth: graph_depth,
            max_visited: self.query_tuning.bfs_memory_budget_bytes
                / self.query_tuning.bfs_bytes_per_node,
            collection,
            // The walk reads the graph at the search's cut.
            scope: &graph_scope,
            overlay: None,
        }) {
            Ok(expansion) => expansion,
            Err(e) => return self.response_error(task, e),
        };
        // 4. Build ranked lists.

        // Inside a transaction, read-your-own-writes: the vector and text legs
        // must also observe this transaction's staged document writes, folded
        // in via the shared overlay splice (reusing the single-source
        // vector/FTS overlay merges). The graph leg's RYOW is a separate
        // concern and is not folded in here. Outside a transaction the
        // committed-only construction below runs unchanged.
        let (mut vector_ranked, mut text_ranked): super::hybrid_overlay::HybridRankedLegs =
            if let Some(txn_id) = task.request.txn_id.filter(|_| cut.merge_overlay) {
                match self.hybrid_ranked_with_overlay(
                    super::hybrid_overlay::HybridOverlayParams {
                        txn_id,
                        database_id: task.request.database_id,
                        tid: tenant_id,
                        collection,
                        vector_field,
                        query_vector,
                        fetch_k,
                        filter_bitmap,
                    },
                    &vector_results,
                    vector_collection,
                    &text_results,
                ) {
                    Ok(ranked) => ranked,
                    Err(e) => return self.response_error(task, e),
                }
            } else {
                let vector_ranked: Vec<RankedResult<HybridFusionKey>> = vector_results
                    .iter()
                    .enumerate()
                    .map(|(rank, r)| RankedResult {
                        document_id: super::vector_search::vector_leg_key(vector_collection, r.id),
                        rank,
                        score: r.distance,
                        source: "vector",
                    })
                    .collect();

                let text_ranked: Vec<RankedResult<HybridFusionKey>> = text_results
                    .iter()
                    .enumerate()
                    .map(|(rank, r)| RankedResult {
                        document_id: HybridFusionKey::for_surrogate(r.doc_id),
                        rank,
                        score: r.score,
                        source: "text",
                    })
                    .collect();
                (vector_ranked, text_ranked)
            };

        // Each leg keeps only the rows the filters and RLS admit, judged
        // before ranking on the transaction's view of each row. The fused
        // top-k then counts only admitted rows. The graph walk reaches rows
        // regardless of the filters. A headless vector hit or a graph node
        // with no row is not admitted.
        let mut graph_ranked = graph_reached_to_ranked_keys(&expansion.reached);
        super::hybrid_key::retain_admitted(&mut vector_ranked, filter_bitmap);
        super::hybrid_key::retain_admitted(&mut text_ranked, filter_bitmap);
        super::hybrid_key::retain_admitted(&mut graph_ranked, filter_bitmap);

        let (k_vector, k_text, k_graph) = rrf_k;
        let fused = reciprocal_rank_fusion_weighted(
            &[vector_ranked, text_ranked, graph_ranked],
            &[k_vector, k_text, k_graph],
            top_k,
        );

        // 5. Materialise results with per-engine rank diagnostics (reusing
        // HybridSearchHit). The fused key is rendered once per row here, at
        // the response envelope; it is the only place the key becomes text.
        let rendered: Vec<(String, &FusedResult<HybridFusionKey>)> = fused
            .iter()
            .map(|f| (f.document_id.to_string(), f))
            .collect();
        let mut results = Vec::with_capacity(rendered.len());
        for (doc_id, f) in &rendered {
            let vector_rank = vector_results.iter().position(|r| {
                super::vector_search::vector_leg_key(vector_collection, r.id) == f.document_id
            });
            let text_rank = text_results
                .iter()
                .position(|r| HybridFusionKey::for_surrogate(r.doc_id) == f.document_id);
            let body = match self.hybrid_hit_body(task, tid, collection, cut, &f.document_id) {
                Ok(b) => b,
                Err(e) => return self.response_error(task, e),
            };
            results.push(super::super::response_codec::HybridSearchHit {
                doc_id,
                score_field: score_alias.unwrap_or("rrf_score"),
                rrf_score: f.rrf_score,
                vector_rank,
                text_rank,
                body,
            });
        }

        if let Some(ref m) = self.metrics {
            m.record_fts_search(0);
        }
        match super::super::response_codec::encode(&results) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

/// Rank the surrogate-bound nodes an expansion reached by hop distance, keyed
/// on [`HybridFusionKey`] so they fuse with the vector and text legs.
///
/// Ties on hop distance break on the surrogate, so the rank order is
/// deterministic. Nodes without a surrogate never enter the list: they have
/// no cross-engine identity to fuse on.
fn graph_reached_to_ranked_keys(
    reached: &[(Surrogate, usize)],
) -> Vec<RankedResult<HybridFusionKey>> {
    let mut sorted: Vec<(Surrogate, usize)> = reached.to_vec();
    sorted.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    sorted
        .into_iter()
        .enumerate()
        .map(|(rank, (surrogate, hop_dist))| RankedResult {
            document_id: HybridFusionKey::for_surrogate(surrogate),
            rank,
            score: hop_dist as f32,
            source: "graph",
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_leg_ranks_by_hop_then_surrogate() {
        let reached = [
            (Surrogate::new(9), 2),
            (Surrogate::new(4), 1),
            (Surrogate::new(2), 1),
        ];
        let ranked = graph_reached_to_ranked_keys(&reached);
        let keys: Vec<HybridFusionKey> = ranked.iter().map(|r| r.document_id).collect();
        assert_eq!(
            keys,
            vec![
                HybridFusionKey::for_surrogate(Surrogate::new(2)),
                HybridFusionKey::for_surrogate(Surrogate::new(4)),
                HybridFusionKey::for_surrogate(Surrogate::new(9)),
            ]
        );
        assert_eq!(ranked[0].rank, 0);
        assert_eq!(ranked[2].score, 2.0);
    }
}
