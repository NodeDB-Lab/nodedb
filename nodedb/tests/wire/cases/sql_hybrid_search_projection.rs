// SPDX-License-Identifier: BUSL-1.1

//! Wire coverage for SQL `rrf_score(...)` document column projection,
//! `SELECT *`, `ORDER BY score ASC`, and secondary sort keys.

use std::collections::HashMap;

use crate::harness::TestServer;

fn parse_score(cell: &str) -> f64 {
    cell.trim()
        .parse::<f64>()
        .unwrap_or_else(|e| panic!("expected numeric score, got {cell:?}: {e}"))
}

async fn seed_schemaless_ranked(server: &TestServer, name: &str) {
    server
        .exec(&format!("CREATE COLLECTION {name}"))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{name}_emb ON {name} (emb) METRIC cosine DIM 4"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE SEARCH INDEX idx_{name}_fts ON {name} (body)"
        ))
        .await
        .unwrap();
    // Three rows with strictly decreasing RRF scores for query vector [1,0,0,0]
    // and query term 'consensus':
    // - best: vector rank 0, text rank 0
    // - mid:  vector rank 1, text rank 1
    // - low:  vector rank 2, no text match
    for (id, title, body, emb) in [
        (
            "best",
            "Alpha Guide",
            "consensus consensus algorithm",
            "1.0, 0.0, 0.0, 0.0",
        ),
        (
            "mid",
            "Beta Notes",
            "consensus overview with extra filler words",
            "0.8, 0.6, 0.0, 0.0",
        ),
        (
            "low",
            "Gamma Log",
            "completely unrelated gardening notes",
            "0.0, 1.0, 0.0, 0.0",
        ),
    ] {
        server
            .exec(&format!(
                "INSERT INTO {name} (id, title, body, emb) \
                 VALUES ('{id}', '{title}', '{body}', ARRAY[{emb}])"
            ))
            .await
            .unwrap();
    }
}

async fn seed_schemaless_tied(server: &TestServer, name: &str) {
    server
        .exec(&format!("CREATE COLLECTION {name}"))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE VECTOR INDEX idx_{name}_emb ON {name} (emb) METRIC cosine DIM 4"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE SEARCH INDEX idx_{name}_fts ON {name} (body)"
        ))
        .await
        .unwrap();
    // Symmetric vector/text ranks produce an exact RRF score tie between d1 and d2:
    // - d1: vector rank 0, text rank 1
    // - d2: vector rank 1, text rank 0
    // - d3: vector rank 2, no text match (strictly lower score)
    for (id, title, body, emb) in [
        (
            "d1",
            "alpha",
            "consensus with several extra padding words",
            "1.0, 0.0, 0.0, 0.0",
        ),
        (
            "d2",
            "zebra",
            "consensus consensus consensus",
            "0.8, 0.6, 0.0, 0.0",
        ),
        ("d3", "middle", "unrelated words", "0.0, 1.0, 0.0, 0.0"),
    ] {
        server
            .exec(&format!(
                "INSERT INTO {name} (id, title, body, emb) \
                 VALUES ('{id}', '{title}', '{body}', ARRAY[{emb}])"
            ))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_search_projects_document_columns_on_schemaless() {
    let server = TestServer::start().await;
    seed_schemaless_ranked(&server, "hsp_schemaless").await;

    let rows = server
        .query_rows(
            "SELECT id, title, body, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_schemaless \
             ORDER BY score DESC LIMIT 5",
        )
        .await
        .expect("hybrid projection on schemaless must succeed");

    assert_eq!(rows.len(), 3, "expected 3 fused rows: {rows:?}");
    let by_id: HashMap<&str, (&str, &str, f64)> = rows
        .iter()
        .map(|r| {
            (
                r[0].as_str(),
                (r[1].as_str(), r[2].as_str(), parse_score(&r[3])),
            )
        })
        .collect();
    assert_eq!(by_id["best"].0, "Alpha Guide");
    assert_eq!(by_id["best"].1, "consensus consensus algorithm");
    assert_eq!(by_id["mid"].0, "Beta Notes");
    assert_eq!(by_id["low"].0, "Gamma Log");
    assert!(by_id["best"].2 > by_id["mid"].2);
    assert!(by_id["mid"].2 > by_id["low"].2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_search_projects_document_columns_on_strict_and_declared_pk() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION hsp_strict_id (\
               id TEXT PRIMARY KEY, title TEXT, body TEXT, emb VECTOR(4)\
             ) WITH (engine = 'document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_hsp_sid_emb ON hsp_strict_id (emb) METRIC cosine DIM 4")
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX idx_hsp_sid_fts ON hsp_strict_id (body)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO hsp_strict_id (id, title, body, emb) VALUES \
             ('s1', 'Strict One', 'consensus protocol', ARRAY[1.0, 0.0, 0.0, 0.0]), \
             ('s2', 'Strict Two', 'distributed state', ARRAY[0.0, 1.0, 0.0, 0.0])",
        )
        .await
        .unwrap();

    let rows = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_strict_id \
             ORDER BY score DESC LIMIT 5",
        )
        .await
        .expect("hybrid projection on document_strict must succeed");
    assert_eq!(rows.len(), 2, "expected 2 strict rows: {rows:?}");
    let strict_titles: HashMap<&str, &str> = rows
        .iter()
        .map(|r| (r[0].as_str(), r[1].as_str()))
        .collect();
    assert_eq!(strict_titles["s1"], "Strict One");
    assert_eq!(strict_titles["s2"], "Strict Two");
    for row in &rows {
        assert!(parse_score(&row[2]) > 0.0);
    }

    // Strict collection with a declared non-`id` primary key column.
    server
        .exec(
            "CREATE COLLECTION hsp_strict_code (\
               code TEXT PRIMARY KEY, title TEXT, body TEXT, emb VECTOR(4)\
             ) WITH (engine = 'document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_hsp_sc_emb ON hsp_strict_code (emb) METRIC cosine DIM 4")
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX idx_hsp_sc_fts ON hsp_strict_code (body)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO hsp_strict_code (code, title, body, emb) VALUES \
             ('k1', 'Keyed One', 'consensus quorum', ARRAY[1.0, 0.0, 0.0, 0.0]), \
             ('k2', 'Keyed Two', 'raft replication', ARRAY[0.0, 1.0, 0.0, 0.0])",
        )
        .await
        .unwrap();

    let rows = server
        .query_rows(
            "SELECT code, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_strict_code \
             ORDER BY score DESC LIMIT 5",
        )
        .await
        .expect("hybrid projection on declared non-id PK must succeed");
    assert_eq!(rows.len(), 2, "expected 2 keyed rows: {rows:?}");
    let keyed_titles: HashMap<&str, &str> = rows
        .iter()
        .map(|r| (r[0].as_str(), r[1].as_str()))
        .collect();
    assert_eq!(keyed_titles["k1"], "Keyed One");
    assert_eq!(keyed_titles["k2"], "Keyed Two");
    for row in &rows {
        assert!(parse_score(&row[2]) > 0.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_triple_search_projects_document_columns() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION hsp_triple").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_hsp_t_emb ON hsp_triple (emb) METRIC cosine DIM 3")
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX idx_hsp_t_fts ON hsp_triple (body)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO hsp_triple (id, title, body, emb) VALUES \
             ('n1', 'Seed Doc', 'alpha omega', ARRAY[1.0, 0.0, 0.0]), \
             ('n2', 'Graph Neighbor', 'unrelated prose', ARRAY[-1.0, 0.0, 0.0]), \
             ('n3', 'Near Vector', 'beta gamma', ARRAY[0.9, 0.1, 0.0])",
        )
        .await
        .unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'hsp_triple' FROM 'n1' TO 'n2' TYPE 'hop'")
        .await
        .unwrap();

    let rows = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0]), \
                      bm25_score(body, 'alpha'), \
                      graph_score(id, 'n1', depth => 1, label => 'hop')\
                    ) AS score \
             FROM hsp_triple \
             ORDER BY score DESC LIMIT 5",
        )
        .await
        .expect("three-source hybrid projection must succeed");

    assert_eq!(rows.len(), 3, "expected all 3 rows: {rows:?}");
    let titles: HashMap<&str, &str> = rows
        .iter()
        .map(|r| (r[0].as_str(), r[1].as_str()))
        .collect();
    assert_eq!(titles["n1"], "Seed Doc");
    assert_eq!(titles["n2"], "Graph Neighbor");
    assert_eq!(titles["n3"], "Near Vector");
    for row in &rows {
        assert!(parse_score(&row[2]) > 0.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_order_by_score_asc_reverses_desc_order() {
    let server = TestServer::start().await;
    seed_schemaless_ranked(&server, "hsp_asc").await;

    let desc_rows = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_asc \
             ORDER BY score DESC LIMIT 5",
        )
        .await
        .expect("ORDER BY score DESC must succeed");

    let asc_rows = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_asc \
             ORDER BY score ASC LIMIT 5",
        )
        .await
        .expect("ORDER BY score ASC must succeed");

    assert_eq!(desc_rows.len(), 3);
    assert_eq!(asc_rows.len(), 3);

    let asc_scores: Vec<f64> = asc_rows.iter().map(|r| parse_score(&r[2])).collect();
    assert!(
        asc_scores.windows(2).all(|w| w[0] <= w[1]),
        "ASC scores must be non-decreasing: {asc_rows:?}"
    );
    let desc_ids: Vec<&str> = desc_rows.iter().map(|r| r[0].as_str()).collect();
    let asc_ids: Vec<&str> = asc_rows.iter().map(|r| r[0].as_str()).collect();
    let mut reversed_desc = desc_ids.clone();
    reversed_desc.reverse();
    assert_eq!(
        asc_ids, reversed_desc,
        "ORDER BY score ASC must reverse strictly distinct DESC order"
    );
    assert_eq!(asc_rows[0][1], "Gamma Log");
    assert_eq!(asc_rows[2][1], "Alpha Guide");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_order_by_honors_secondary_sort_keys() {
    let server = TestServer::start().await;
    seed_schemaless_tied(&server, "hsp_ties").await;

    let desc_id_asc = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_ties \
             ORDER BY score DESC, id ASC LIMIT 5",
        )
        .await
        .expect("ORDER BY score DESC, id ASC must succeed");
    let ids_desc_asc: Vec<&str> = desc_id_asc.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        ids_desc_asc,
        vec!["d1", "d2", "d3"],
        "score DESC, id ASC must break tie with d1 before d2: {desc_id_asc:?}"
    );
    assert!(
        (parse_score(&desc_id_asc[0][2]) - parse_score(&desc_id_asc[1][2])).abs() < 1e-12,
        "d1 and d2 must have tied scores: {desc_id_asc:?}"
    );

    let desc_id_desc = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_ties \
             ORDER BY score DESC, id DESC LIMIT 5",
        )
        .await
        .expect("ORDER BY score DESC, id DESC must succeed");
    let ids_desc_desc: Vec<&str> = desc_id_desc.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        ids_desc_desc,
        vec!["d2", "d1", "d3"],
        "score DESC, id DESC must break tie with d2 before d1: {desc_id_desc:?}"
    );

    let asc_title_desc = server
        .query_rows(
            "SELECT id, title, \
                    rrf_score(\
                      vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
                      bm25_score(body, 'consensus')\
                    ) AS score \
             FROM hsp_ties \
             ORDER BY score ASC, title DESC LIMIT 5",
        )
        .await
        .expect("ORDER BY score ASC, title DESC must succeed");
    let titles_asc_desc: Vec<&str> = asc_title_desc.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(
        titles_asc_desc,
        vec!["middle", "zebra", "alpha"],
        "score ASC, title DESC must place lowest score first then break tie by title DESC: {asc_title_desc:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hybrid_search_select_star_returns_document_columns_and_score() {
    let server = TestServer::start().await;
    seed_schemaless_ranked(&server, "hsp_star").await;

    let rows = server
        .query_named_rows(
            "SELECT * \
             FROM hsp_star \
             ORDER BY rrf_score(\
               vector_distance(emb, ARRAY[1.0, 0.0, 0.0, 0.0]), \
               bm25_score(body, 'consensus')\
             ) DESC LIMIT 5",
        )
        .await
        .expect("SELECT * on hybrid search must succeed");

    assert_eq!(rows.len(), 3, "expected 3 rows: {rows:?}");
    assert_eq!(rows[0].get("id").map(String::as_str), Some("best"));
    assert_eq!(
        rows[0].get("title").map(String::as_str),
        Some("Alpha Guide")
    );
    assert_eq!(
        rows[0].get("body").map(String::as_str),
        Some("consensus consensus algorithm")
    );
    let score = rows[0]
        .get("rrf_score")
        .expect("SELECT * must include rrf_score");
    assert!(parse_score(score) > 0.0);
}
