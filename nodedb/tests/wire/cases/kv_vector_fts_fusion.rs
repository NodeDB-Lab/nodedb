// SPDX-License-Identifier: BUSL-1.1

//! End-to-end coverage for vector search, full-text search, hybrid RRF,
//! `GRAPH RAG FUSION`, index backfill, DML maintenance, and WAL replay on KV
//! collections.

use crate::harness::TestServer;

async fn assert_kv_search_suite(server: &TestServer, coll: &str) {
    let vec_rows = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} \
             ORDER BY vector_distance(emb, ARRAY[1.0, 0.0]) LIMIT 5"
        ))
        .await
        .expect("vector ORDER BY search on kv collection must succeed");
    assert_eq!(vec_rows.len(), 3, "expected 3 vector hits: {vec_rows:?}");
    assert_eq!(vec_rows[0][0], "n1", "nearest vector must be n1");
    assert_eq!(
        vec_rows[0][1], "quantum photons",
        "vector hit must hydrate non-NULL title: {vec_rows:?}"
    );
    for row in &vec_rows {
        assert!(
            !row[1].trim().is_empty(),
            "every vector hit must hydrate title: {row:?}"
        );
    }

    let fts_rows = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} \
             WHERE text_match(title, 'quantum') ORDER BY id"
        ))
        .await
        .expect("text_match on kv collection must succeed");
    let fts_ids: Vec<&str> = fts_rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        fts_ids,
        vec!["n1", "n3"],
        "text_match must return matching kv rows: {fts_rows:?}"
    );
    assert_eq!(fts_rows[0][1], "quantum photons");
    assert_eq!(fts_rows[1][1], "quantum gravity");

    let bm25_rows = server
        .query_rows(&format!(
            "SELECT id, bm25_score(title, 'photons') AS score FROM {coll} \
             WHERE text_match(title, 'photons') ORDER BY score DESC"
        ))
        .await
        .expect("bm25_score on kv collection must succeed");
    assert_eq!(bm25_rows.len(), 1, "expected 1 bm25 hit: {bm25_rows:?}");
    assert_eq!(bm25_rows[0][0], "n1");
    let bm25_val: f64 = bm25_rows[0][1]
        .trim()
        .parse()
        .expect("bm25_score must be a finite number");
    assert!(bm25_val > 0.0, "bm25_score must be positive: {bm25_val}");

    let hybrid_rows = server
        .query_rows(&format!(
            "SELECT id, rrf_score(\
                vector_distance(emb, ARRAY[1.0, 0.0]), \
                bm25_score(title, 'quantum')\
             ) AS score \
             FROM {coll} \
             ORDER BY score DESC LIMIT 5"
        ))
        .await
        .expect("hybrid rrf_score query on kv collection must succeed");
    assert!(
        !hybrid_rows.is_empty(),
        "hybrid search must return fused rows"
    );
    assert_eq!(
        hybrid_rows[0][0], "n1",
        "n1 matches both vector and text legs: {hybrid_rows:?}"
    );
    let rrf_val: f64 = hybrid_rows[0][1]
        .trim()
        .parse()
        .expect("rrf_score must be numeric");
    assert!(rrf_val > 0.0, "rrf_score must be positive: {rrf_val}");

    let rag2 = server
        .query_text(&format!(
            "GRAPH RAG FUSION ON {coll} \
             QUERY ARRAY[1.0, 0.0] \
             VECTOR_FIELD 'emb' \
             VECTOR_TOP_K 1 \
             EXPANSION_DEPTH 1 \
             EDGE_LABEL 'cites' \
             FINAL_TOP_K 5"
        ))
        .await
        .expect("2-source GRAPH RAG FUSION on kv collection must succeed")
        .join("");
    assert!(
        rag2.contains("n1"),
        "2-source fusion must return seed n1: {rag2}"
    );
    assert!(
        rag2.contains("n2"),
        "2-source fusion must expand to graph neighbor n2: {rag2}"
    );

    let rag3 = server
        .fusion_hits(&format!(
            "GRAPH RAG FUSION ON {coll} \
             QUERY ARRAY[1.0, 0.0] \
             VECTOR_FIELD 'emb' \
             VECTOR_TOP_K 1 \
             BM25 'photons' ON 'title' \
             EXPANSION_DEPTH 1 \
             EDGE_LABEL 'cites' \
             FINAL_TOP_K 5 \
             RRF_K (60.0, 1.0, 60.0)"
        ))
        .await
        .expect("3-source GRAPH RAG FUSION on kv collection must succeed");
    let rag3_blob = format!("{rag3:?}");
    assert!(
        rag3_blob.contains("n1") && rag3_blob.contains("n2"),
        "3-source fusion must return seed n1 and neighbor n2: {rag3_blob}"
    );
    let best_score = rag3
        .iter()
        .filter_map(|r| r.get("rrf_score").and_then(serde_json::Value::as_f64))
        .fold(f64::NEG_INFINITY, f64::max);
    assert!(
        best_score > 0.5,
        "vector and BM25 legs must fuse on one key for n1: best_score={best_score}, hits={rag3_blob}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_index_before_insert_vector_fts_hybrid_and_fusion() {
    let server = TestServer::start().await;
    let coll = "kv_vf_before";
    server
        .exec(&format!(
            "CREATE COLLECTION {coll} \
             (id TEXT PRIMARY KEY, title TEXT, emb VECTOR(2)) \
             WITH (engine = 'kv')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{coll}_emb ON {coll} (emb) METRIC cosine DIM 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE SEARCH INDEX idx_{coll}_fts ON {coll} FIELDS title ANALYZER 'standard'"
        ))
        .await
        .unwrap();

    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('n1', 'quantum photons', ARRAY[1.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('n2', 'classical optics', ARRAY[-1.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('n3', 'quantum gravity', ARRAY[0.7, 0.7])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{coll}' FROM 'n1' TO 'n2' TYPE 'cites'"
        ))
        .await
        .unwrap();

    assert_kv_search_suite(&server, coll).await;

    // Restart and confirm WAL replay preserves vector, FTS, hybrid, and fusion.
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_kv_search_suite(&server, coll).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_index_after_insert_backfills_vector_and_fts() {
    let server = TestServer::start().await;
    let coll = "kv_vf_after";
    server
        .exec(&format!(
            "CREATE COLLECTION {coll} \
             (id TEXT PRIMARY KEY, title TEXT, emb VECTOR(2)) \
             WITH (engine = 'kv')"
        ))
        .await
        .unwrap();

    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('n1', 'quantum photons', ARRAY[1.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('n2', 'classical optics', ARRAY[-1.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('n3', 'quantum gravity', ARRAY[0.7, 0.7])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{coll}' FROM 'n1' TO 'n2' TYPE 'cites'"
        ))
        .await
        .unwrap();

    // Without CREATE VECTOR INDEX, vector search answers as it does on a document collection.
    let no_idx = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} \
             ORDER BY vector_distance(emb, ARRAY[1.0, 0.0]) LIMIT 5"
        ))
        .await;
    assert!(
        no_idx.is_ok(),
        "kv collection without CREATE VECTOR INDEX answers like a document collection: {no_idx:?}"
    );

    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{coll}_emb ON {coll} (emb) METRIC cosine DIM 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE SEARCH INDEX idx_{coll}_fts ON {coll} FIELDS title ANALYZER 'standard'"
        ))
        .await
        .unwrap();

    assert_kv_search_suite(&server, coll).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_update_delete_and_truncate_maintain_vector_and_fts() {
    let server = TestServer::start().await;
    let coll = "kv_vf_dml";
    server
        .exec(&format!(
            "CREATE COLLECTION {coll} \
             (id TEXT PRIMARY KEY, title TEXT, emb VECTOR(2)) \
             WITH (engine = 'kv')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{coll}_emb ON {coll} (emb) METRIC cosine DIM 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE SEARCH INDEX idx_{coll}_fts ON {coll} FIELDS title ANALYZER 'standard'"
        ))
        .await
        .unwrap();

    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('u1', 'alpha boson', ARRAY[1.0, 0.0])"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {coll} (id, title, emb) VALUES ('u2', 'beta lepton', ARRAY[0.0, 1.0])"
        ))
        .await
        .unwrap();

    // A KV UPDATE takes literal values only, so an upsert replaces u1's text and
    // vector direction.
    server
        .exec(&format!(
            "UPSERT INTO {coll} (id, title, emb) VALUES ('u1', 'gamma neutron', ARRAY[0.0, 1.0])"
        ))
        .await
        .unwrap();

    let old_fts = server
        .query_rows(&format!(
            "SELECT id FROM {coll} WHERE text_match(title, 'alpha')"
        ))
        .await
        .unwrap();
    assert!(
        old_fts.is_empty(),
        "stale FTS term must not match after UPDATE: {old_fts:?}"
    );
    let new_fts = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} WHERE text_match(title, 'neutron')"
        ))
        .await
        .unwrap();
    assert_eq!(new_fts.len(), 1);
    assert_eq!(new_fts[0][0], "u1");
    assert_eq!(new_fts[0][1], "gamma neutron");

    let after_upd_vec = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} \
             ORDER BY vector_distance(emb, ARRAY[0.0, 1.0]) LIMIT 5"
        ))
        .await
        .unwrap();
    assert_eq!(after_upd_vec.len(), 2);
    let u1_row = after_upd_vec
        .iter()
        .find(|r| r[0] == "u1")
        .expect("u1 must remain in vector index after UPDATE");
    assert_eq!(u1_row[1], "gamma neutron");

    // DELETE: remove u1 from both vector and FTS indexes.
    server
        .exec(&format!("DELETE FROM {coll} WHERE id = 'u1'"))
        .await
        .unwrap();
    let after_del_fts = server
        .query_rows(&format!(
            "SELECT id FROM {coll} WHERE text_match(title, 'neutron')"
        ))
        .await
        .unwrap();
    assert!(
        after_del_fts.is_empty(),
        "deleted row must leave FTS index: {after_del_fts:?}"
    );
    let after_del_vec = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} \
             ORDER BY vector_distance(emb, ARRAY[0.0, 1.0]) LIMIT 5"
        ))
        .await
        .unwrap();
    assert_eq!(after_del_vec.len(), 1, "only u2 remains: {after_del_vec:?}");
    assert_eq!(after_del_vec[0][0], "u2");

    // TRUNCATE: clear remaining vector and FTS entries.
    server.exec(&format!("TRUNCATE {coll}")).await.unwrap();
    let after_trunc_fts = server
        .query_rows(&format!(
            "SELECT id FROM {coll} WHERE text_match(title, 'lepton')"
        ))
        .await
        .unwrap();
    assert!(
        after_trunc_fts.is_empty(),
        "truncated collection must return no FTS hits: {after_trunc_fts:?}"
    );
    let after_trunc_vec = server
        .query_rows(&format!(
            "SELECT id, title FROM {coll} \
             ORDER BY vector_distance(emb, ARRAY[0.0, 1.0]) LIMIT 5"
        ))
        .await
        .unwrap();
    assert!(
        after_trunc_vec.is_empty(),
        "truncated collection must return no vector hits: {after_trunc_vec:?}"
    );
}
