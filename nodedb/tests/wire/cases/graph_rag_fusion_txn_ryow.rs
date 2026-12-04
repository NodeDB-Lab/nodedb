// SPDX-License-Identifier: BUSL-1.1

//! Read-your-own-writes inside a `BEGIN` transaction block for `GRAPH RAG FUSION`
//! and `SEARCH ... USING FUSION(...)`, covering vector, BM25, and graph legs
//! across staged inserts, updates, deletes, `ROLLBACK`, and `COMMIT`.

use crate::harness::TestServer;

async fn setup_fusion_collection(server: &TestServer, name: &str) {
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
}

async fn fusion_hits(server: &TestServer, sql: &str) -> Vec<serde_json::Value> {
    server
        .fusion_hits(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn node_ids(hits: &[serde_json::Value]) -> Vec<String> {
    hits.iter()
        .map(|row| {
            row.get("node_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| panic!("missing node_id: {row}"))
                .to_string()
        })
        .collect()
}

fn hit_named<'a>(hits: &'a [serde_json::Value], id: &str) -> &'a serde_json::Value {
    let found: Vec<&serde_json::Value> = hits
        .iter()
        .filter(|row| row.get("node_id").and_then(serde_json::Value::as_str) == Some(id))
        .collect();
    assert_eq!(
        found.len(),
        1,
        "expected exactly one hit named {id:?}; got {hits:?}"
    );
    found[0]
}

fn hop_distance(hit: &serde_json::Value) -> Option<u64> {
    hit.get("hop_distance").and_then(serde_json::Value::as_u64)
}

fn vector_rank(hit: &serde_json::Value) -> Option<u64> {
    hit.get("vector_rank").and_then(serde_json::Value::as_u64)
}

/// Inside `BEGIN` on a fresh collection, both `GRAPH RAG FUSION` and
/// `SEARCH ... USING FUSION` see staged seed (`hop_distance = 0`), staged
/// neighbor (`hop_distance = 1`), and staged text-only doc in 3-source BM25,
/// and all staged writes persist after `COMMIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_ryow_sees_staged_inserts_edges_and_bm25_and_persists_on_commit() {
    let server = TestServer::start().await;
    let col = "ragf_ryow_ins";
    setup_fusion_collection(&server, col).await;

    server.exec("BEGIN").await.unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('seed', ARRAY[1.0, 0.0, 0.0], 'seed document')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('nbr', ARRAY[0.0, 1.0, 0.0], 'neighbor document')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, body) \
             VALUES ('txt_only', 'quantum lattice resonance')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{col}' FROM 'seed' TO 'nbr' TYPE 'hop'"
        ))
        .await
        .unwrap();

    let rag_2src = format!(
        "GRAPH RAG FUSION ON {col} \
         QUERY ARRAY[1.0, 0.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 1 \
         EXPANSION_DEPTH 1 \
         EDGE_LABEL 'hop' \
         FINAL_TOP_K 10"
    );
    let search_2src = format!(
        "SEARCH {col} USING FUSION(\
         ARRAY[1.0, 0.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 1 \
         DEPTH 1 \
         LABEL 'hop' \
         TOP 10)"
    );
    let rag_3src = format!(
        "GRAPH RAG FUSION ON {col} \
         QUERY ARRAY[1.0, 0.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 1 \
         BM25 'quantum' ON 'body' \
         EXPANSION_DEPTH 1 \
         EDGE_LABEL 'hop' \
         FINAL_TOP_K 10 \
         RRF_K (60.0, 35.0, 50.0)"
    );
    let search_3src = format!(
        "SEARCH {col} USING FUSION(\
         ARRAY[1.0, 0.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 1 \
         BM25 'quantum' ON 'body' \
         DEPTH 1 \
         LABEL 'hop' \
         TOP 10 \
         RRF_K (60.0, 35.0, 50.0))"
    );

    for sql in [&rag_2src, &search_2src] {
        let hits = fusion_hits(&server, sql).await;
        let seed = hit_named(&hits, "seed");
        assert_eq!(vector_rank(seed), Some(0), "seed vector_rank in {hits:?}");
        assert_eq!(hop_distance(seed), Some(0), "seed hop_distance in {hits:?}");
        let nbr = hit_named(&hits, "nbr");
        assert_eq!(hop_distance(nbr), Some(1), "nbr hop_distance in {hits:?}");
    }

    for sql in [&rag_3src, &search_3src] {
        let hits = fusion_hits(&server, sql).await;
        let ids = node_ids(&hits);
        assert!(
            ids.contains(&"txt_only".to_string()),
            "3-source BM25 must see staged text-only doc; got {hits:?}"
        );
        assert_eq!(hop_distance(hit_named(&hits, "seed")), Some(0));
        assert_eq!(hop_distance(hit_named(&hits, "nbr")), Some(1));
    }

    server.exec("COMMIT").await.unwrap();

    // After COMMIT, all staged writes remain visible on both SQL surfaces.
    for sql in [&rag_3src, &search_3src] {
        let hits = fusion_hits(&server, sql).await;
        let ids = node_ids(&hits);
        assert!(
            ids.contains(&"txt_only".to_string()),
            "committed text-only doc must persist; got {hits:?}"
        );
        assert_eq!(hop_distance(hit_named(&hits, "seed")), Some(0));
        assert_eq!(hop_distance(hit_named(&hits, "nbr")), Some(1));
    }
}

/// Inside `BEGIN`, staged `UPDATE` of a committed doc's vector/text, staged
/// `DELETE` of a committed doc, and staged edge insert/delete are reflected
/// immediately. After `ROLLBACK`, committed state returns unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_ryow_reflects_staged_update_delete_and_reverts_on_rollback() {
    let server = TestServer::start().await;
    let col = "ragf_ryow_rb";
    setup_fusion_collection(&server, col).await;

    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('c1', ARRAY[1.0, 0.0, 0.0], 'comet alpha')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('c2', ARRAY[0.0, 1.0, 0.0], 'pulsar beta')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('c3', ARRAY[0.0, 0.0, 1.0], 'quasar gamma')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('c4', ARRAY[-1.0, 0.0, 0.0], 'magnetar epsilon')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{col}' FROM 'c1' TO 'c3' TYPE 'hop'"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{col}' FROM 'c1' TO 'c4' TYPE 'hop'"
        ))
        .await
        .unwrap();

    let query_x = format!(
        "GRAPH RAG FUSION ON {col} \
         QUERY ARRAY[1.0, 0.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 1 \
         EXPANSION_DEPTH 1 \
         EDGE_LABEL 'hop' \
         FINAL_TOP_K 10"
    );
    let query_y = format!(
        "GRAPH RAG FUSION ON {col} \
         QUERY ARRAY[0.0, 1.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 1 \
         EXPANSION_DEPTH 1 \
         EDGE_LABEL 'hop' \
         FINAL_TOP_K 10"
    );
    let query_bm25 = |term: &str| {
        format!(
            "GRAPH RAG FUSION ON {col} \
             QUERY ARRAY[1.0, 0.0, 0.0] \
             VECTOR_FIELD 'embedding' \
             VECTOR_TOP_K 1 \
             BM25 '{term}' ON 'body' \
             EXPANSION_DEPTH 1 \
             EDGE_LABEL 'hop' \
             FINAL_TOP_K 10 \
             RRF_K (60.0, 35.0, 50.0)"
        )
    };

    // Baseline committed state.
    let base = fusion_hits(&server, &query_x).await;
    assert_eq!(hop_distance(hit_named(&base, "c1")), Some(0));
    assert_eq!(hop_distance(hit_named(&base, "c3")), Some(1));
    assert_eq!(hop_distance(hit_named(&base, "c4")), Some(1));

    server.exec("BEGIN").await.unwrap();
    server
        .exec(&format!(
            "UPDATE {col} SET embedding = ARRAY[1.0, 0.0, 0.0], body = 'nebula delta' \
             WHERE id = 'c2'"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "UPDATE {col} SET embedding = ARRAY[0.0, 1.0, 0.0], body = 'shifted omega' \
             WHERE id = 'c1'"
        ))
        .await
        .unwrap();
    server
        .exec(&format!("DELETE FROM {col} WHERE id = 'c3'"))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('s1', ARRAY[0.0, 0.0, 1.0], 'staged spark')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{col}' FROM 'c2' TO 's1' TYPE 'hop'"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH DELETE EDGE IN '{col}' FROM 'c1' TO 'c4' TYPE 'hop'"
        ))
        .await
        .unwrap();

    // Updated `c2` is now rank 0 on x-axis and expands to staged neighbor `s1`.
    let staged_x = fusion_hits(&server, &query_x).await;
    let staged_x_ids = node_ids(&staged_x);
    assert_eq!(vector_rank(hit_named(&staged_x, "c2")), Some(0));
    assert_eq!(hop_distance(hit_named(&staged_x, "c2")), Some(0));
    assert_eq!(hop_distance(hit_named(&staged_x, "s1")), Some(1));
    assert!(!staged_x_ids.contains(&"c1".to_string()), "{staged_x:?}");
    assert!(!staged_x_ids.contains(&"c3".to_string()), "{staged_x:?}");

    // Staged doc delete of `c3` and edge delete of `c1 -> c4` both hide neighbors.
    let staged_y = fusion_hits(&server, &query_y).await;
    let staged_y_ids = node_ids(&staged_y);
    assert_eq!(hop_distance(hit_named(&staged_y, "c1")), Some(0));
    assert!(!staged_y_ids.contains(&"c3".to_string()), "{staged_y:?}");
    assert!(!staged_y_ids.contains(&"c4".to_string()), "{staged_y:?}");

    // BM25 sees updated `c2` text and hides overwritten `c1` and deleted `c3` text.
    let bm25_nebula = fusion_hits(&server, &query_bm25("nebula")).await;
    assert!(node_ids(&bm25_nebula).contains(&"c2".to_string()));
    let bm25_comet = fusion_hits(&server, &query_bm25("comet")).await;
    assert!(
        !node_ids(&bm25_comet).contains(&"c1".to_string()),
        "overwritten text on c1 must not match: {bm25_comet:?}"
    );
    let bm25_quasar = fusion_hits(&server, &query_bm25("quasar")).await;
    assert!(
        !node_ids(&bm25_quasar).contains(&"c3".to_string()),
        "deleted doc c3 must not match BM25: {bm25_quasar:?}"
    );

    server.exec("ROLLBACK").await.unwrap();

    // Committed state returns after ROLLBACK.
    let after_rb = fusion_hits(&server, &query_x).await;
    let after_rb_ids = node_ids(&after_rb);
    assert_eq!(vector_rank(hit_named(&after_rb, "c1")), Some(0));
    assert_eq!(hop_distance(hit_named(&after_rb, "c1")), Some(0));
    assert_eq!(hop_distance(hit_named(&after_rb, "c3")), Some(1));
    assert_eq!(hop_distance(hit_named(&after_rb, "c4")), Some(1));
    assert!(!after_rb_ids.contains(&"c2".to_string()), "{after_rb:?}");
    assert!(!after_rb_ids.contains(&"s1".to_string()), "{after_rb:?}");

    let rb_quasar = fusion_hits(&server, &query_bm25("quasar")).await;
    assert!(
        node_ids(&rb_quasar).contains(&"c3".to_string()),
        "deleted doc c3 must return after ROLLBACK: {rb_quasar:?}"
    );
}

/// Committed `UPDATE` and `DELETE` inside `BEGIN` persist after `COMMIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_ryow_commit_persists_staged_update_and_delete() {
    let server = TestServer::start().await;
    let col = "ragf_ryow_ud";
    setup_fusion_collection(&server, col).await;

    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('a', ARRAY[1.0, 0.0, 0.0], 'old alpha')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {col} (id, embedding, body) \
             VALUES ('b', ARRAY[0.0, 1.0, 0.0], 'old beta')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "GRAPH INSERT EDGE IN '{col}' FROM 'a' TO 'b' TYPE 'hop'"
        ))
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec(&format!(
            "UPDATE {col} SET embedding = ARRAY[1.0, 0.0, 0.0], body = 'fresh zenith' \
             WHERE id = 'b'"
        ))
        .await
        .unwrap();
    server
        .exec(&format!("DELETE FROM {col} WHERE id = 'a'"))
        .await
        .unwrap();

    let check_sql = format!(
        "SEARCH {col} USING FUSION(\
         ARRAY[1.0, 0.0, 0.0] \
         VECTOR_FIELD 'embedding' \
         VECTOR_TOP_K 5 \
         BM25 'zenith' ON 'body' \
         DEPTH 1 \
         LABEL 'hop' \
         TOP 10 \
         RRF_K (60.0, 35.0, 50.0))"
    );
    let in_txn = fusion_hits(&server, &check_sql).await;
    let in_txn_ids = node_ids(&in_txn);
    assert!(in_txn_ids.contains(&"b".to_string()), "{in_txn:?}");
    assert!(!in_txn_ids.contains(&"a".to_string()), "{in_txn:?}");

    server.exec("COMMIT").await.unwrap();

    let committed = fusion_hits(&server, &check_sql).await;
    let committed_ids = node_ids(&committed);
    assert!(committed_ids.contains(&"b".to_string()), "{committed:?}");
    assert!(!committed_ids.contains(&"a".to_string()), "{committed:?}");
}
