// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for `GRAPH RAG FUSION` and `SEARCH ... USING FUSION` defaults and
//! parameter validation across `document_strict`, `schemaless`, and
//! `engine='vector'` collections.

use crate::harness::TestServer;

fn node_ids(results: &[serde_json::Value]) -> Vec<String> {
    results
        .iter()
        .map(|r| {
            r.get("node_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| panic!("fusion hit missing node_id: {r}"))
                .to_string()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_vector_field_resolves_for_strict_and_schemaless() {
    let server = TestServer::start().await;

    // Strict collection with a declared vector column.
    server
        .exec(
            "CREATE COLLECTION fsurf_strict (code TEXT PRIMARY KEY, emb VECTOR(2)) \
             WITH (engine = 'document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_fsurf_strict ON fsurf_strict (emb) METRIC cosine DIM 2")
        .await
        .unwrap();
    server
        .exec("INSERT INTO fsurf_strict (code, emb) VALUES ('seed', '[1.0, 0.0]')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO fsurf_strict (code, emb) VALUES ('hop1', '[-1.0, 0.0]')")
        .await
        .unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'fsurf_strict' FROM 'seed' TO 'hop1' TYPE 'link'")
        .await
        .unwrap();

    for sql in [
        "GRAPH RAG FUSION ON fsurf_strict QUERY ARRAY[1.0, 0.0] \
         VECTOR_TOP_K 1 EXPANSION_DEPTH 1 EDGE_LABEL 'link' FINAL_TOP_K 5",
        "SEARCH fsurf_strict USING FUSION(ARRAY[1.0, 0.0] \
         VECTOR_TOP_K 1 DEPTH 1 LABEL 'link' TOP 5)",
    ] {
        let hits = server
            .fusion_hits(sql)
            .await
            .unwrap_or_else(|e| panic!("strict default VECTOR_FIELD failed ({sql}): {e}"));
        let ids = node_ids(&hits);
        assert!(
            ids.contains(&"seed".to_string()) && ids.contains(&"hop1".to_string()),
            "expected seed and hop1 for {sql}; got {ids:?}"
        );
    }

    // Schemaless collection with one named vector index.
    server
        .exec("CREATE COLLECTION fsurf_schemaless")
        .await
        .unwrap();
    server
        .exec(
            "CREATE VECTOR INDEX idx_fsurf_sl ON fsurf_schemaless (emb) \
             METRIC cosine DIM 2",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO fsurf_schemaless (id, emb) VALUES ('s1', ARRAY[1.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("INSERT INTO fsurf_schemaless (id, emb) VALUES ('s2', ARRAY[-1.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'fsurf_schemaless' FROM 's1' TO 's2' TYPE 'link'")
        .await
        .unwrap();

    let hits = server
        .fusion_hits(
            "GRAPH RAG FUSION ON fsurf_schemaless QUERY ARRAY[1.0, 0.0] \
             VECTOR_TOP_K 1 EXPANSION_DEPTH 1 EDGE_LABEL 'link' FINAL_TOP_K 5",
        )
        .await
        .expect("schemaless default VECTOR_FIELD must resolve");
    let ids = node_ids(&hits);
    assert!(
        ids.contains(&"s1".to_string()) && ids.contains(&"s2".to_string()),
        "expected s1 and s2; got {ids:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_vector_field_resolves_for_vector_primary_collection() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION fsurf_vp (id TEXT PRIMARY KEY, vec VECTOR(2)) \
             WITH (engine = 'vector', vector_field = 'vec', dim = 2)",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO fsurf_vp (id, vec) VALUES ('v1', ARRAY[1.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("INSERT INTO fsurf_vp (id, vec) VALUES ('v2', ARRAY[-1.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'fsurf_vp' FROM 'v1' TO 'v2' TYPE 'link'")
        .await
        .unwrap();

    let hits = server
        .fusion_hits(
            "GRAPH RAG FUSION ON fsurf_vp QUERY ARRAY[1.0, 0.0] \
             VECTOR_TOP_K 1 EXPANSION_DEPTH 1 EDGE_LABEL 'link' FINAL_TOP_K 5",
        )
        .await
        .expect("vector-primary default VECTOR_FIELD must resolve");
    let ids = node_ids(&hits);
    assert!(
        ids.contains(&"v1".to_string()) && ids.contains(&"v2".to_string()),
        "expected v1 and v2 on vector-primary; got {ids:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ambiguous_default_vector_field_refuses_multi_vector_collection() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION fsurf_multi").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_fm_a ON fsurf_multi (emb_a) METRIC cosine DIM 2")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_fm_b ON fsurf_multi (emb_b) METRIC cosine DIM 2")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO fsurf_multi (id, emb_a, emb_b) \
             VALUES ('m1', ARRAY[1.0, 0.0], ARRAY[0.0, 1.0])",
        )
        .await
        .unwrap();

    let err = server
        .query_text(
            "GRAPH RAG FUSION ON fsurf_multi QUERY ARRAY[1.0, 0.0] \
             VECTOR_TOP_K 1 FINAL_TOP_K 5",
        )
        .await
        .expect_err("ambiguous default VECTOR_FIELD must be refused");
    assert!(
        err.contains("emb_a") && err.contains("emb_b"),
        "ambiguity error must name the vector fields; got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bm25_clause_runs_without_explicit_rrf_k_and_refuses_invalid_shapes() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION fsurf_bm25").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_fb_emb ON fsurf_bm25 (emb) METRIC cosine DIM 2")
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX idx_fb_fts ON fsurf_bm25 FIELDS body ANALYZER 'standard'")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO fsurf_bm25 (id, body, emb) \
             VALUES ('near', 'plain prose', ARRAY[1.0, 0.0])",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO fsurf_bm25 (id, body, emb) \
             VALUES ('wordy', 'entangled photons', ARRAY[-1.0, 0.0])",
        )
        .await
        .unwrap();

    // Omitting RRF_K with BM25 runs three-source fusion and surfaces the text-only hit.
    let hits = server
        .fusion_hits(
            "GRAPH RAG FUSION ON fsurf_bm25 QUERY ARRAY[1.0, 0.0] \
             VECTOR_TOP_K 1 BM25 'entangled' ON 'body' EXPANSION_DEPTH 1 FINAL_TOP_K 5",
        )
        .await
        .expect("BM25 with omitted RRF_K must run three-source fusion");
    let ids = node_ids(&hits);
    assert!(
        ids.contains(&"wordy".to_string()),
        "text-only hit must appear when RRF_K is omitted; got {ids:?}"
    );

    // Unknown BM25 field is refused even when RRF_K is omitted.
    server
        .expect_error(
            "GRAPH RAG FUSION ON fsurf_bm25 QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
             BM25 'entangled' ON 'ghost' FINAL_TOP_K 5",
            "42703",
        )
        .await;

    // BM25 without ON '<field>' is refused.
    server
        .expect_error(
            "GRAPH RAG FUSION ON fsurf_bm25 QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
             BM25 'entangled' FINAL_TOP_K 5",
            "42601",
        )
        .await;

    // BM25 paired with a two-value RRF_K is refused.
    server
        .expect_error(
            "GRAPH RAG FUSION ON fsurf_bm25 QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
             BM25 'entangled' ON 'body' RRF_K (60.0, 35.0) FINAL_TOP_K 5",
            "22023",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_positive_rrf_k_is_refused() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION fsurf_rrfk").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_fr_emb ON fsurf_rrfk (emb) METRIC cosine DIM 2")
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX idx_fr_fts ON fsurf_rrfk FIELDS body ANALYZER 'standard'")
        .await
        .unwrap();

    for sql in [
        "GRAPH RAG FUSION ON fsurf_rrfk QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' RRF_K (-1.0, 35.0)",
        "GRAPH RAG FUSION ON fsurf_rrfk QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' RRF_K (0.0, 35.0)",
        "GRAPH RAG FUSION ON fsurf_rrfk QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' RRF_K (60.0, -5.0)",
        "GRAPH RAG FUSION ON fsurf_rrfk QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' BM25 'q' ON 'body' RRF_K (60.0, 0.0, 35.0)",
        "SEARCH fsurf_rrfk USING FUSION(ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' RRF_K (-1.0, 35.0))",
    ] {
        server.expect_error(sql, "22023").await;
    }
}
