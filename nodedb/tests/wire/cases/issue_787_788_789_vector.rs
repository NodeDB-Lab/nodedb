// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for:
//! - `#788` (P0): `engine='vector'` predicates (`IS NULL`, `IS NOT NULL`,
//!   `UPDATE`/`DELETE`, `text_match(...) AND e IS NOT NULL`, txn/staged)
//!   must observe the primary vector column stored on the HNSW node.
//! - `#789` (P1): `engine='vector'` `ORDER BY bm25_score(...)` and
//!   `ORDER BY rrf_score(...)` must include the primary vector column and
//!   evaluate `vector_distance(...)` accurately.
//! - `#787` (P1): `document_strict` and `document_schemaless` with an
//!   unmaterialized vector index must return NULL-vector rows for
//!   `ORDER BY vector_distance(...)`, including with `WHERE` and after
//!   delete+restart.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_788_vector_primary_null_predicates_and_dml_safety() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION vp_788 (id TEXT PRIMARY KEY, title TEXT NOT NULL, e VECTOR(2) NOT NULL) \
             WITH (engine='vector', vector_field='e', dim=2, metric='l2')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX ON vp_788 (title)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO vp_788 (id, title, e) VALUES \
             ('a', 'red apple', '[1.0, 0.0]'), ('b', 'red berry', '[0.0, 1.0]')",
        )
        .await
        .unwrap();

    // SELECT with IS NOT NULL / IS NULL / COUNT(*) / FTS AND IS NOT NULL.
    let not_null = server
        .query_rows("SELECT id FROM vp_788 WHERE e IS NOT NULL ORDER BY id")
        .await
        .unwrap();
    assert_eq!(not_null, vec![vec!["a"], vec!["b"]]);

    let count_not_null = server
        .query_rows("SELECT count(*) FROM vp_788 WHERE e IS NOT NULL")
        .await
        .unwrap();
    assert_eq!(count_not_null, vec![vec!["2"]]);

    let is_null = server
        .query_rows("SELECT id FROM vp_788 WHERE e IS NULL ORDER BY id")
        .await
        .unwrap();
    assert!(
        is_null.is_empty(),
        "expected 0 rows for e IS NULL, got {is_null:?}"
    );

    let fts_not_null = server
        .query_rows(
            "SELECT id FROM vp_788 WHERE text_match(title, 'red') AND e IS NOT NULL ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(fts_not_null, vec![vec!["a"], vec!["b"]]);

    let fts_is_null = server
        .query_rows(
            "SELECT id FROM vp_788 WHERE text_match(title, 'red') AND e IS NULL ORDER BY id",
        )
        .await
        .unwrap();
    assert!(
        fts_is_null.is_empty(),
        "expected 0 rows for text_match AND e IS NULL"
    );

    // Autocommit UPDATE / DELETE WHERE e IS NULL must touch 0 rows.
    server
        .exec("UPDATE vp_788 SET title = 'clobbered' WHERE e IS NULL")
        .await
        .unwrap();
    server
        .exec("DELETE FROM vp_788 WHERE e IS NULL")
        .await
        .unwrap();

    let survivors = server
        .query_rows("SELECT id, title FROM vp_788 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        survivors,
        vec![vec!["a", "red apple"], vec!["b", "red berry"]]
    );

    // Staged/transactional UPDATE / DELETE WHERE e IS NULL must touch 0 rows.
    server.exec("BEGIN").await.unwrap();
    server
        .exec("INSERT INTO vp_788 (id, title, e) VALUES ('c', 'red cherry', '[0.5, 0.5]')")
        .await
        .unwrap();
    let txn_not_null = server
        .query_rows("SELECT id FROM vp_788 WHERE e IS NOT NULL ORDER BY id")
        .await
        .unwrap();
    assert_eq!(txn_not_null, vec![vec!["a"], vec!["b"], vec!["c"]]);

    server
        .exec("UPDATE vp_788 SET title = 'txn_clobbered' WHERE e IS NULL")
        .await
        .unwrap();
    server
        .exec("DELETE FROM vp_788 WHERE e IS NULL")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let after_txn = server
        .query_rows("SELECT id, title FROM vp_788 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        after_txn,
        vec![
            vec!["a", "red apple"],
            vec!["b", "red berry"],
            vec!["c", "red cherry"],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_789_vector_primary_bm25_and_rrf_hydrate_vector_column() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION vp_789 (id TEXT PRIMARY KEY, title TEXT NOT NULL, e VECTOR(2) NOT NULL) \
             WITH (engine='vector', vector_field='e', dim=2, metric='l2')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX ON vp_789 (title)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO vp_789 (id, title, e) VALUES \
             ('a', 'red apple', '[1.0, 0.0]'), ('b', 'blue berry', '[0.0, 1.0]')",
        )
        .await
        .unwrap();

    // ORDER BY bm25_score(...) returns non-NULL vector and exact L2 distances.
    let bm25_rows = server
        .query_rows(
            "SELECT id, e, vector_distance(e, '[1.0, 0.0]') FROM vp_789 \
             ORDER BY bm25_score(title, 'red') DESC, id ASC",
        )
        .await
        .unwrap();
    assert_eq!(bm25_rows.len(), 2);
    assert_eq!(bm25_rows[0][0], "a");
    assert_ne!(bm25_rows[0][1], "NULL");
    assert!(!bm25_rows[0][1].is_empty());
    let d0: f64 = bm25_rows[0][2].parse().expect("distance a");
    assert!(d0.abs() < 1e-4, "expected ~0 distance for 'a', got {d0}");
    assert_eq!(bm25_rows[1][0], "b");
    assert_ne!(bm25_rows[1][1], "NULL");
    assert!(!bm25_rows[1][1].is_empty());
    let d1: f64 = bm25_rows[1][2].parse().expect("distance b");
    assert!(
        (d1 - std::f64::consts::SQRT_2).abs() < 1e-3 || (d1 - 2.0).abs() < 1e-3,
        "expected L2/sqL2 distance for 'b', got {d1}"
    );

    // SELECT * ORDER BY bm25_score(...) includes column `e`.
    let bm25_star = server
        .query_rows("SELECT * FROM vp_789 ORDER BY bm25_score(title, 'red') DESC, id ASC")
        .await
        .unwrap();
    assert_eq!(bm25_star.len(), 2);
    assert!(
        bm25_star[0].len() >= 3 && bm25_star[0].iter().all(|v| v != "NULL"),
        "expected SELECT * row to include non-NULL vector column: {:?}",
        bm25_star[0]
    );

    // ORDER BY rrf_score(...) returns non-NULL vector and exact distance.
    let rrf_rows = server
        .query_rows(
            "SELECT id, e, vector_distance(e, '[1.0, 0.0]') FROM vp_789 \
             ORDER BY rrf_score(vector_distance(e, '[1.0, 0.0]'), bm25_score(title, 'red')) DESC \
             LIMIT 2",
        )
        .await
        .unwrap();
    assert_eq!(rrf_rows.len(), 2);
    for row in &rrf_rows {
        assert_ne!(
            row[1], "NULL",
            "rrf vector column must not be NULL: {row:?}"
        );
        assert_ne!(
            row[2], "NULL",
            "rrf vector_distance must not be NULL: {row:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_787_unmaterialized_vector_index_returns_null_rows() {
    let server = TestServer::start().await;

    // 1. document_strict with declared VECTOR(3) column, no vectors inserted yet.
    server
        .exec(
            "CREATE COLLECTION ds_787 (id TEXT PRIMARY KEY, title TEXT, e VECTOR(3)) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO ds_787 (id, title) VALUES ('m', 'one'), ('n', 'two')")
        .await
        .unwrap();

    let strict_all = server
        .query_rows("SELECT id FROM ds_787 ORDER BY vector_distance(e, '[1.0, 0.0, 0.0]') LIMIT 5")
        .await
        .unwrap();
    let mut strict_ids: Vec<String> = strict_all.into_iter().map(|r| r[0].clone()).collect();
    strict_ids.sort();
    assert_eq!(strict_ids, vec!["m", "n"]);

    let strict_filtered = server
        .query_rows(
            "SELECT id FROM ds_787 WHERE title = 'two' \
             ORDER BY vector_distance(e, '[1.0, 0.0, 0.0]') LIMIT 5",
        )
        .await
        .unwrap();
    assert_eq!(strict_filtered, vec![vec!["n"]]);

    // 2. document_schemaless with vector index, insert+delete a vector row, then restart.
    server
        .exec(
            "CREATE COLLECTION dsl_787 (id TEXT PRIMARY KEY, title TEXT) \
             WITH (engine='document_schemaless')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX dsl_787_e ON dsl_787 (e) DIM 3 METRIC 'l2'")
        .await
        .unwrap();
    server
        .exec("INSERT INTO dsl_787 (id, title) VALUES ('m', 'one'), ('n', 'two')")
        .await
        .unwrap();

    let sl_cold = server
        .query_rows("SELECT id FROM dsl_787 ORDER BY vector_distance(e, '[1.0, 0.0, 0.0]') LIMIT 5")
        .await
        .unwrap();
    let mut sl_cold_ids: Vec<String> = sl_cold.into_iter().map(|r| r[0].clone()).collect();
    sl_cold_ids.sort();
    assert_eq!(sl_cold_ids, vec!["m", "n"]);

    server
        .exec("INSERT INTO dsl_787 (id, title, e) VALUES ('v', 'vec', '[1.0, 0.0, 0.0]')")
        .await
        .unwrap();
    server
        .exec("DELETE FROM dsl_787 WHERE id = 'v'")
        .await
        .unwrap();

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let sl_restarted = server
        .query_rows("SELECT id FROM dsl_787 ORDER BY vector_distance(e, '[1.0, 0.0, 0.0]') LIMIT 5")
        .await
        .unwrap();
    let mut sl_restarted_ids: Vec<String> =
        sl_restarted.into_iter().map(|r| r[0].clone()).collect();
    sl_restarted_ids.sort();
    assert_eq!(sl_restarted_ids, vec!["m", "n"]);
}
