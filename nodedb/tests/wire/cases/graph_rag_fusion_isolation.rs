// SPDX-License-Identifier: BUSL-1.1

//! Per-collection isolation of graph node surrogates in fusion and hybrid search.
//!
//! Two collections inside one tenant share node names (`'a'`, `'c'`) while each
//! collection's documents hold distinct global surrogates. Graph RAG fusion,
//! `SEARCH ... USING FUSION`, `DROP COLLECTION`, and three-source SQL `rrf_score`
//! must resolve only the queried collection's surrogate bindings.

use std::collections::HashMap;

use crate::harness::TestServer;

async fn setup_pair_collection(server: &TestServer, name: &str) {
    server
        .exec(&format!("CREATE COLLECTION {name}"))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{name}_emb ON {name} METRIC cosine DIM 3"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {name} (id, embedding) VALUES ('a', ARRAY[1.0, 0.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {name} (id, embedding) VALUES ('c', ARRAY[-1.0, 0.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{name}' FROM 'a' TO 'c' TYPE 'hop'"
        ))
        .await
        .unwrap();
}

async fn setup_triple_pair_collection(server: &TestServer, name: &str) {
    server
        .exec(&format!("CREATE COLLECTION {name}"))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{name}_emb ON {name} METRIC cosine DIM 3"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE SEARCH INDEX idx_{name}_fts ON {name} FIELDS body ANALYZER 'standard'"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {name} (id, body, embedding) \
             VALUES ('a', 'alpha omega', ARRAY[1.0, 0.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {name} (id, body, embedding) \
             VALUES ('c', 'unrelated content', ARRAY[-1.0, 0.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{name}' FROM 'a' TO 'c' TYPE 'hop'"
        ))
        .await
        .unwrap();
}

fn hit_named<'a>(hits: &'a [serde_json::Value], node_id: &str) -> &'a serde_json::Value {
    let matches: Vec<&serde_json::Value> = hits
        .iter()
        .filter(|r| r.get("node_id").and_then(|v| v.as_str()) == Some(node_id))
        .collect();
    assert_eq!(
        matches.len(),
        1,
        "expected exactly one hit named {node_id:?}; got {hits:?}"
    );
    matches[0]
}

fn assert_seed_and_neighbor(hits: &[serde_json::Value], context: &str) {
    let seed = hit_named(hits, "a");
    assert_eq!(
        seed.get("hop_distance").and_then(serde_json::Value::as_u64),
        Some(0),
        "{context}: seed 'a' must have hop_distance 0, not NULL; got {hits:?}"
    );
    let neighbor = hit_named(hits, "c");
    assert_eq!(
        neighbor
            .get("hop_distance")
            .and_then(serde_json::Value::as_u64),
        Some(1),
        "{context}: expanded neighbor 'c' must have hop_distance 1; got {hits:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_rag_fusion_and_search_fusion_isolate_shared_node_ids() {
    let server = TestServer::start().await;
    setup_pair_collection(&server, "x1").await;
    setup_pair_collection(&server, "x2").await;

    let rag_x1 = server
        .fusion_hits(
            "GRAPH RAG FUSION ON x1 \
             QUERY ARRAY[1.0, 0.0, 0.0] \
             VECTOR_FIELD 'embedding' \
             VECTOR_TOP_K 1 \
             EXPANSION_DEPTH 1 \
             EDGE_LABEL 'hop' \
             FINAL_TOP_K 5",
        )
        .await
        .expect("GRAPH RAG FUSION ON x1 must succeed");
    assert_seed_and_neighbor(&rag_x1, "GRAPH RAG FUSION ON x1");

    let rag_x2 = server
        .fusion_hits(
            "GRAPH RAG FUSION ON x2 \
             QUERY ARRAY[1.0, 0.0, 0.0] \
             VECTOR_FIELD 'embedding' \
             VECTOR_TOP_K 1 \
             EXPANSION_DEPTH 1 \
             EDGE_LABEL 'hop' \
             FINAL_TOP_K 5",
        )
        .await
        .expect("GRAPH RAG FUSION ON x2 must succeed");
    assert_seed_and_neighbor(&rag_x2, "GRAPH RAG FUSION ON x2");

    let search_x1 = server
        .fusion_hits(
            "SEARCH x1 USING FUSION(\
             ARRAY[1.0, 0.0, 0.0] \
             VECTOR_FIELD 'embedding' \
             VECTOR_TOP_K 1 \
             DEPTH 1 LABEL 'hop' \
             TOP 5 \
             RRF_K (60.0, 35.0))",
        )
        .await
        .expect("SEARCH x1 USING FUSION must succeed");
    assert_seed_and_neighbor(&search_x1, "SEARCH x1 USING FUSION");

    server
        .exec("DROP COLLECTION x2")
        .await
        .expect("DROP COLLECTION x2 must succeed");

    let rag_x1_after_drop = server
        .fusion_hits(
            "GRAPH RAG FUSION ON x1 \
             QUERY ARRAY[1.0, 0.0, 0.0] \
             VECTOR_FIELD 'embedding' \
             VECTOR_TOP_K 1 \
             EXPANSION_DEPTH 1 \
             EDGE_LABEL 'hop' \
             FINAL_TOP_K 5",
        )
        .await
        .expect("GRAPH RAG FUSION ON x1 after DROP COLLECTION x2 must succeed");
    assert_seed_and_neighbor(&rag_x1_after_drop, "GRAPH RAG FUSION ON x1 after drop");

    let search_x1_after_drop = server
        .fusion_hits(
            "SEARCH x1 USING FUSION(\
             ARRAY[1.0, 0.0, 0.0] \
             VECTOR_FIELD 'embedding' \
             VECTOR_TOP_K 1 \
             DEPTH 1 LABEL 'hop' \
             TOP 5 \
             RRF_K (60.0, 35.0))",
        )
        .await
        .expect("SEARCH x1 USING FUSION after DROP COLLECTION x2 must succeed");
    assert_seed_and_neighbor(&search_x1_after_drop, "SEARCH x1 USING FUSION after drop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_source_rrf_score_is_isolated_across_shared_node_ids() {
    let server = TestServer::start().await;
    setup_triple_pair_collection(&server, "t_iso_x1").await;
    setup_triple_pair_collection(&server, "t_iso_x2").await;

    let score_map = |rows: Vec<Vec<String>>| -> HashMap<String, f64> {
        rows.into_iter()
            .map(|r| {
                assert_eq!(r.len(), 2, "expected (id, score); got {r:?}");
                let score = r[1]
                    .trim()
                    .parse::<f64>()
                    .unwrap_or_else(|e| panic!("non-numeric score {:?}: {e}", r[1]));
                (r[0].clone(), score)
            })
            .collect()
    };

    let low_k_rows = server
        .query_rows(
            "SELECT id, \
             rrf_score(\
               vector_distance(embedding, ARRAY[1.0, 0.0, 0.0]), \
               bm25_score(body, 'alpha'), \
               graph_score(id, 'a', depth => 1, label => 'hop'), \
               60.0, 60.0, 1.0\
             ) AS score \
             FROM t_iso_x1 \
             LIMIT 10",
        )
        .await
        .expect("low graph_k triple rrf_score on t_iso_x1 must succeed");
    let low_k = score_map(low_k_rows);

    let high_k_rows = server
        .query_rows(
            "SELECT id, \
             rrf_score(\
               vector_distance(embedding, ARRAY[1.0, 0.0, 0.0]), \
               bm25_score(body, 'alpha'), \
               graph_score(id, 'a', depth => 1, label => 'hop'), \
               60.0, 60.0, 10000.0\
             ) AS score \
             FROM t_iso_x1 \
             LIMIT 10",
        )
        .await
        .expect("high graph_k triple rrf_score on t_iso_x1 must succeed");
    let high_k = score_map(high_k_rows);

    let low_a = low_k
        .get("a")
        .copied()
        .unwrap_or_else(|| panic!("seed 'a' missing from low_k results: {low_k:?}"));
    let high_a = high_k
        .get("a")
        .copied()
        .unwrap_or_else(|| panic!("seed 'a' missing from high_k results: {high_k:?}"));
    assert!(
        low_a > high_a + 0.1,
        "graph leg must contribute to seed 'a' in t_iso_x1 despite t_iso_x2 sharing ids: \
         low_k={low_a}, high_k={high_a}"
    );

    let low_c = low_k
        .get("c")
        .copied()
        .unwrap_or_else(|| panic!("neighbor 'c' missing from low_k results: {low_k:?}"));
    let high_c = high_k
        .get("c")
        .copied()
        .unwrap_or_else(|| panic!("neighbor 'c' missing from high_k results: {high_k:?}"));
    assert!(
        low_c > high_c + 0.1,
        "graph leg must contribute to neighbor 'c' in t_iso_x1 despite t_iso_x2 sharing ids: \
         low_k={low_c}, high_k={high_c}"
    );
}
