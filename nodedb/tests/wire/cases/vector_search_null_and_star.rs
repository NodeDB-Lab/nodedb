// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for Track 2B:
//! - `#738`: `ORDER BY vector_distance(...)` includes rows with `NULL` vectors
//!   (`NULLS LAST` for `ASC`, `NULLS FIRST` for `DESC`).
//! - `#740`: `SELECT *` with `ORDER BY vector_distance(...)` or `text_match`
//!   hides translator-injected `_surrogate`/`distance`/`score`/`fuzzy` while
//!   preserving genuine user columns named `distance`.

use crate::harness::TestServer;

async fn ids(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_distance_includes_null_vector_rows_on_strict_and_schemaless() {
    let srv = TestServer::start().await;

    // document_strict
    srv.exec(
        "CREATE TABLE vec_null_strict (id TEXT PRIMARY KEY, emb VECTOR(2), tag TEXT) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create vec_null_strict");
    srv.exec("CREATE VECTOR INDEX idx_vns ON vec_null_strict (emb) METRIC l2 DIM 2")
        .await
        .expect("create vector index");
    srv.exec("INSERT INTO vec_null_strict (id, emb, tag) VALUES ('a', [1.0, 0.0], 'k')")
        .await
        .expect("insert a");
    srv.exec("INSERT INTO vec_null_strict (id, emb, tag) VALUES ('b', [5.0, 0.0], 'k')")
        .await
        .expect("insert b");
    srv.exec("INSERT INTO vec_null_strict (id, emb, tag) VALUES ('n', NULL, 'k')")
        .await
        .expect("insert n");

    let strict_asc = ids(
        &srv,
        "SELECT id FROM vec_null_strict ORDER BY vector_distance(emb, [0.0, 0.0]) ASC",
    )
    .await;
    assert_eq!(strict_asc, vec!["a", "b", "n"]);

    let strict_desc = ids(
        &srv,
        "SELECT id FROM vec_null_strict ORDER BY vector_distance(emb, [0.0, 0.0]) DESC",
    )
    .await;
    assert_eq!(strict_desc, vec!["n", "b", "a"]);

    // document_schemaless
    srv.exec("CREATE COLLECTION vec_null_open WITH (engine = 'document_schemaless')")
        .await
        .expect("create vec_null_open");
    srv.exec("CREATE VECTOR INDEX idx_vno ON vec_null_open (emb) METRIC l2 DIM 2")
        .await
        .expect("create vector index open");
    srv.exec("INSERT INTO vec_null_open (id, emb) VALUES ('o1', [2.0, 0.0])")
        .await
        .expect("insert o1");
    srv.exec("INSERT INTO vec_null_open (id, emb) VALUES ('o_null', NULL)")
        .await
        .expect("insert o_null");

    let open_asc = ids(
        &srv,
        "SELECT id FROM vec_null_open ORDER BY vector_distance(emb, [0.0, 0.0]) ASC",
    )
    .await;
    assert_eq!(open_asc, vec!["o1", "o_null"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_star_hides_injected_search_keys_and_preserves_user_distance_col() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE TABLE star_vec_user_dist (id TEXT PRIMARY KEY, distance INT, emb VECTOR(2)) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create star_vec_user_dist");
    srv.exec("CREATE VECTOR INDEX idx_svud ON star_vec_user_dist (emb) METRIC l2 DIM 2")
        .await
        .expect("create vector index");
    srv.exec("INSERT INTO star_vec_user_dist (id, distance, emb) VALUES ('r1', 42, [1.0, 0.0])")
        .await
        .expect("insert r1");

    let rows = srv
        .query_named_rows(
            "SELECT * FROM star_vec_user_dist ORDER BY vector_distance(emb, [0.0, 0.0]) LIMIT 1",
        )
        .await
        .expect("select * vector search");
    assert_eq!(rows.len(), 1);
    assert!(
        !rows[0].contains_key("_surrogate"),
        "SELECT * must not leak _surrogate: {:?}",
        rows[0]
    );
    assert_eq!(
        rows[0].get("distance").map(String::as_str),
        Some("42"),
        "genuine user column named distance must be preserved: {:?}",
        rows[0]
    );

    // Closed-schema table WITHOUT a distance column: SELECT * must not leak distance or _surrogate.
    srv.exec(
        "CREATE TABLE star_vec_plain (id TEXT PRIMARY KEY, label TEXT, emb VECTOR(2)) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create star_vec_plain");
    srv.exec("CREATE VECTOR INDEX idx_svp ON star_vec_plain (emb) METRIC l2 DIM 2")
        .await
        .expect("create vector index");
    srv.exec("INSERT INTO star_vec_plain (id, label, emb) VALUES ('p1', 'ok', [1.0, 0.0])")
        .await
        .expect("insert p1");

    let plain_rows = srv
        .query_named_rows(
            "SELECT * FROM star_vec_plain ORDER BY vector_distance(emb, [0.0, 0.0]) LIMIT 1",
        )
        .await
        .expect("select * plain vector search");
    assert_eq!(plain_rows.len(), 1);
    assert!(!plain_rows[0].contains_key("_surrogate"));
    assert!(!plain_rows[0].contains_key("distance"));

    // Text search: SELECT * must not leak score, fuzzy, or _surrogate.
    srv.exec(
        "CREATE TABLE star_fts_plain (id TEXT PRIMARY KEY, body TEXT) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create star_fts_plain");
    srv.exec("CREATE SEARCH INDEX idx_sfp ON star_fts_plain (body)")
        .await
        .expect("create search index");
    srv.exec("INSERT INTO star_fts_plain (id, body) VALUES ('t1', 'hello world')")
        .await
        .expect("insert t1");

    let fts_rows = srv
        .query_named_rows("SELECT * FROM star_fts_plain WHERE text_match(body, 'hello')")
        .await
        .expect("select * text_match");
    assert_eq!(fts_rows.len(), 1);
    assert!(!fts_rows[0].contains_key("_surrogate"));
    assert!(!fts_rows[0].contains_key("score"));
    assert!(!fts_rows[0].contains_key("fuzzy"));
}
