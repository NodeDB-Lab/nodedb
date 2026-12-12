// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire integration tests for vector search issues:
//! - #567: Vector index METRIC respected in SEARCH, ORDER BY vector_distance(),
//!   and scalar SELECT vector_distance(), plus explicit operator overrides.
//! - #570: CREATE VECTOR INDEX backfills existing schemaless, named-field,
//!   strict, bitemporal, and transactional rows immediately and cleanly fails
//!   closed on dimension mismatches.
//! - #569: Outer WHERE on a vector k-NN CTE or derived subquery executes after
//!   the inner LIMIT/top_k cut.
//! - #572: Unindexed ORDER BY vector_distance() falls back to exact scan rather
//!   than returning 0 rows, while explicit SEARCH ... USING VECTOR rejects an
//!   unindexed collection cleanly.
//! - #573: ORDER BY vector_distance() without LIMIT returns all matching rows
//!   (including > 10 rows and across bitemporal AS OF SYSTEM TIME), not 10.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::harness::TestServer;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64
}

// ── Issue #567: METRIC configuration and scalar/search agreement ─────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_567_vector_index_metric_governs_search_order_by_and_scalar() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION m_cos")
        .await
        .expect("create cosine collection");
    server
        .exec("CREATE VECTOR INDEX idx_m_cos ON m_cos (embedding) METRIC cosine DIM 2")
        .await
        .expect("create cosine index");

    // `close_norm` is close in L2 to [1, 0] (d^2 = 0.01 + 1.0 = 1.01) yet tilted.
    // `far_parallel` has L2 d^2 = (100 - 1)^2 = 9801 yet cosine distance = 0.0!
    // Under L2 `close_norm` wins; under COSINE `far_parallel` MUST win.
    server
        .exec("INSERT INTO m_cos (id, embedding) VALUES ('close_norm', ARRAY[1.1, 1.0])")
        .await
        .unwrap();
    server
        .exec("INSERT INTO m_cos (id, embedding) VALUES ('far_parallel', ARRAY[100.0, 0.0])")
        .await
        .unwrap();

    let search_ids = server
        .query_text("SEARCH m_cos USING VECTOR(embedding, ARRAY[1.0, 0.0], 1)")
        .await
        .expect("SEARCH with configured cosine metric");
    assert_eq!(search_ids, vec!["far_parallel".to_string()]);

    let order_ids = server
        .query_text(
            "SELECT id FROM m_cos \
             ORDER BY vector_distance(embedding, ARRAY[1.0, 0.0]) LIMIT 1",
        )
        .await
        .expect("ORDER BY vector_distance with configured cosine metric");
    assert_eq!(order_ids, vec!["far_parallel".to_string()]);

    let scalar_rows = server
        .query_rows(
            "SELECT id, vector_distance(embedding, ARRAY[1.0, 0.0]) AS d, \
                    vector_cosine_distance(embedding, ARRAY[1.0, 0.0]) AS c \
             FROM m_cos ORDER BY id",
        )
        .await
        .expect("scalar vector_distance must match configured cosine metric");
    assert_eq!(scalar_rows.len(), 2);
    for row in &scalar_rows {
        let d: f64 = row[1].parse().expect("numeric d");
        let c: f64 = row[2].parse().expect("numeric c");
        assert!(
            (d - c).abs() < 1e-5,
            "scalar vector_distance must match vector_cosine_distance on cosine collection: d={d}, c={c}"
        );
    }

    // Inner-product collection: [10, 0] yields dot product 10 (-10 negated),
    // beating [1, 0] (dot product 1 -> -1).
    server
        .exec("CREATE COLLECTION m_ip")
        .await
        .expect("create ip collection");
    server
        .exec("CREATE VECTOR INDEX idx_m_ip ON m_ip (embedding) METRIC inner_product DIM 2")
        .await
        .unwrap();
    server
        .exec("INSERT INTO m_ip (id, embedding) VALUES ('unit', ARRAY[1.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("INSERT INTO m_ip (id, embedding) VALUES ('big_dot', ARRAY[10.0, 0.0])")
        .await
        .unwrap();

    let ip_search = server
        .query_text("SEARCH m_ip USING VECTOR(embedding, ARRAY[1.0, 0.0], 1)")
        .await
        .unwrap();
    assert_eq!(ip_search, vec!["big_dot".to_string()]);

    let ip_order = server
        .query_text(
            "SELECT id FROM m_ip ORDER BY vector_distance(embedding, ARRAY[1.0, 0.0]) LIMIT 1",
        )
        .await
        .unwrap();
    assert_eq!(ip_order, vec!["big_dot".to_string()]);

    // Explicit <=> overrides an inner_product collection back to cosine, where 'unit' and
    // 'big_dot' tie at 0.0 while orthogonal [0, 5] loses cleanly.
    server
        .exec("INSERT INTO m_ip (id, embedding) VALUES ('ortho', ARRAY[0.0, 5.0])")
        .await
        .unwrap();
    let override_cos = server
        .query_text("SELECT id FROM m_ip ORDER BY embedding <=> ARRAY[0.0, 1.0] LIMIT 1")
        .await
        .unwrap();
    assert_eq!(override_cos, vec!["ortho".to_string()]);
}

// ── Issue #570: CREATE VECTOR INDEX backfills existing rows immediately ──────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_570_create_vector_index_backfills_schemaless_strict_bitemporal_and_txn() {
    let server = TestServer::start().await;

    // 1. Schemaless unnamed index created AFTER rows are inserted.
    server.exec("CREATE COLLECTION bf_bare").await.unwrap();
    server
        .exec("INSERT INTO bf_bare (id, embedding) VALUES ('a', ARRAY[100.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("INSERT INTO bf_bare (id, embedding) VALUES ('b', ARRAY[1.1, 1.0])")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_bf_bare ON bf_bare METRIC cosine DIM 2")
        .await
        .expect("backfill unnamed schemaless index");

    let bare_hits = server
        .query_text("SEARCH bf_bare USING VECTOR(embedding, ARRAY[1.0, 0.0], 2)")
        .await
        .expect("search backfilled unnamed index before restart");
    assert_eq!(bare_hits, vec!["a".to_string(), "b".to_string()]);

    let stats_rows = server
        .query_rows("SHOW VECTOR INDEX status ON bf_bare")
        .await
        .expect("SHOW VECTOR INDEX works for unnamed backfilled index");
    assert!(!stats_rows.is_empty());

    // Drop and re-create with different DIM (fail closed when rows disagree, succeed on match).
    server.exec("DROP INDEX idx_bf_bare").await.unwrap();
    server
        .expect_error(
            "CREATE VECTOR INDEX idx_bf_bare_bad ON bf_bare METRIC l2 DIM 4",
            "dimension",
        )
        .await;
    server
        .exec("CREATE VECTOR INDEX idx_bf_bare_l2 ON bf_bare (embedding) METRIC l2 DIM 2")
        .await
        .expect("fresh index succeeds after refused dim mismatch");
    let l2_hits = server
        .query_text("SEARCH bf_bare USING VECTOR(embedding, ARRAY[1.0, 0.0], 1)")
        .await
        .unwrap();
    assert_eq!(l2_hits, vec!["b".to_string()]);

    // 2. Strict document collection where rows exist BEFORE CREATE VECTOR INDEX (L2 -> cosine).
    server
        .exec(
            "CREATE COLLECTION bf_strict (id TEXT PRIMARY KEY, emb VECTOR(2)) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO bf_strict (id, emb) VALUES ('close', '[1.1, 1.0]')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO bf_strict (id, emb) VALUES ('parallel', '[100.0, 0.0]')")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_bf_strict ON bf_strict (emb) METRIC cosine DIM 2")
        .await
        .expect("backfill strict collection updating implicit L2 to cosine");
    let strict_hits = server
        .query_text("SEARCH bf_strict USING VECTOR(emb, ARRAY[1.0, 0.0], 1)")
        .await
        .unwrap();
    assert_eq!(strict_hits, vec!["parallel".to_string()]);

    // 3. Bitemporal collection preserves historical sys_from across backfill.
    server
        .exec("CREATE COLLECTION bf_bt WITH (engine='document_schemaless', bitemporal=true)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO bf_bt (id, emb) VALUES ('v1', ARRAY[1.0, 0.0])")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let ts_before = now_ms();
    tokio::time::sleep(Duration::from_millis(50)).await;
    server
        .exec("INSERT INTO bf_bt (id, emb) VALUES ('v2', ARRAY[0.0, 1.0])")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_bf_bt ON bf_bt (emb) METRIC cosine DIM 2")
        .await
        .unwrap();
    let before_cut = server
        .query_text(&format!(
            "SELECT id FROM bf_bt AS OF SYSTEM TIME {ts_before} \
             ORDER BY vector_distance(emb, ARRAY[0.0, 1.0])"
        ))
        .await
        .expect("bitemporal AS OF SYSTEM TIME query over backfilled index");
    assert_eq!(before_cut, vec!["v1".to_string()]);

    // 4. Transactional BEGIN; CREATE VECTOR INDEX ...; COMMIT; backfills pre-existing rows.
    server.exec("CREATE COLLECTION bf_txn").await.unwrap();
    server
        .exec("INSERT INTO bf_txn (id, embedding) VALUES ('t1', ARRAY[1.0, 0.0])")
        .await
        .unwrap();
    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_bf_txn ON bf_txn (embedding) METRIC cosine DIM 2")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();
    let txn_hits = server
        .query_text("SEARCH bf_txn USING VECTOR(embedding, ARRAY[1.0, 0.0], 1)")
        .await
        .unwrap();
    assert_eq!(txn_hits, vec!["t1".to_string()]);
}

// ── Issue #569: Outer WHERE on k-NN CTE and subquery runs after LIMIT ────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_569_outer_where_runs_after_knn_limit_for_cte_and_subquery() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION knn_cte").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_knn_cte ON knn_cte (emb) METRIC cosine DIM 3")
        .await
        .unwrap();

    for (id, tag, vec) in [
        ("r1", "keep", "1.0, 0.0, 0.0"),
        ("r2", "drop", "0.99, 0.1, 0.0"),
        ("r3", "keep", "0.0, 1.0, 0.0"),
        ("r4", "keep", "0.0, 0.0, 1.0"),
    ] {
        server
            .exec(&format!(
                "INSERT INTO knn_cte (id, tag, emb) VALUES ('{id}', '{tag}', ARRAY[{vec}])"
            ))
            .await
            .unwrap();
    }

    // CTE wrapping SEARCH(..., 2): nearest 2 are r1(keep), r2(drop); outer WHERE keeps only r1.
    let cte_rows = server
        .query_text(
            "WITH top2 AS (SEARCH knn_cte USING VECTOR(emb, ARRAY[1.0, 0.0, 0.0], 2)) \
             SELECT id FROM top2 WHERE tag = 'keep'",
        )
        .await
        .unwrap();
    assert_eq!(cte_rows, vec!["r1".to_string()]);

    // CTE wrapping ORDER BY ... LIMIT 2: identical post-cut semantics.
    let cte_order_rows = server
        .query_text(
            "WITH top2 AS (\
                SELECT id, tag FROM knn_cte \
                ORDER BY vector_distance(emb, ARRAY[1.0, 0.0, 0.0]) LIMIT 2\
             ) SELECT id FROM top2 WHERE tag = 'keep'",
        )
        .await
        .unwrap();
    assert_eq!(cte_order_rows, vec!["r1".to_string()]);

    // Derived subquery returning empty when every top-k neighbor fails outer WHERE.
    let empty_outer = server
        .query_text(
            "SELECT id FROM \
             (SEARCH knn_cte USING VECTOR(emb, ARRAY[0.99, 0.1, 0.0], 1)) s \
             WHERE s.tag = 'keep'",
        )
        .await
        .unwrap();
    assert!(
        empty_outer.is_empty(),
        "nearest 1 was r2 ('drop'), so outer WHERE must return empty: {empty_outer:?}"
    );
}

// ── Issue #572: Unindexed ORDER BY falls back to Scan; SEARCH errors ─────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_572_unindexed_order_by_exact_scan_and_empty_indexed_search() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION no_idx_docs").await.unwrap();
    for (id, x) in [("n0", 0.0f32), ("n1", 1.0), ("n2", 5.0)] {
        server
            .exec(&format!(
                "INSERT INTO no_idx_docs (id, emb) VALUES ('{id}', ARRAY[{x}, 0.0, 0.0])"
            ))
            .await
            .unwrap();
    }

    // ORDER BY vector_distance without index must scan and sort all rows.
    let sorted = server
        .query_text(
            "SELECT id FROM no_idx_docs ORDER BY vector_distance(emb, ARRAY[0.2, 0.0, 0.0])",
        )
        .await
        .expect("unindexed ORDER BY vector_distance must scan");
    assert_eq!(
        sorted,
        vec!["n0".to_string(), "n1".to_string(), "n2".to_string()]
    );

    // Explicit SEARCH without index must error with 42704, collection/column, and hint.
    let err = server
        .client
        .simple_query("SEARCH no_idx_docs USING VECTOR(emb, ARRAY[0.0, 0.0, 0.0], 2)")
        .await
        .expect_err("SEARCH without vector index must fail");
    let db_err = err.as_db_error().expect("expected DbError");
    assert_eq!(db_err.code().code(), "42704");
    assert!(
        db_err.message().contains("no_idx_docs") && db_err.message().contains("emb"),
        "expected collection and column in message, got: {}",
        db_err.message()
    );
    assert_eq!(
        db_err.hint(),
        Some("CREATE VECTOR INDEX ON no_idx_docs (emb)")
    );

    // Indexed collection with 0 rows inserted returns 0 rows cleanly on SEARCH.
    server.exec("CREATE COLLECTION empty_idx").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_empty ON empty_idx (emb) METRIC cosine DIM 3")
        .await
        .unwrap();
    let empty_hits = server
        .query_text("SEARCH empty_idx USING VECTOR(emb, ARRAY[1.0, 0.0, 0.0], 5)")
        .await
        .expect("SEARCH on empty indexed collection returns empty rows cleanly");
    assert!(empty_hits.is_empty());
}

// ── Issue #573: Unbounded ORDER BY vector_distance returns ALL matching rows ──

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_573_unbounded_order_by_vector_distance_returns_all_rows() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION all_vecs").await.unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_all_vecs ON all_vecs (emb) METRIC l2 DIM 2")
        .await
        .unwrap();

    for i in 0..25usize {
        let grp = if i % 2 == 0 { "even" } else { "odd" };
        server
            .exec(&format!(
                "INSERT INTO all_vecs (id, grp, emb) VALUES ('r{i:02}', '{grp}', ARRAY[{}.0, 0.0])",
                i
            ))
            .await
            .unwrap();
    }

    let all_rows = server
        .query_text("SELECT id FROM all_vecs ORDER BY vector_distance(emb, ARRAY[0.0, 0.0])")
        .await
        .expect("unbounded ORDER BY vector_distance must return all 25 rows");
    assert_eq!(
        all_rows.len(),
        25,
        "expected all 25 rows, got {}",
        all_rows.len()
    );
    assert_eq!(all_rows[0], "r00");
    assert_eq!(all_rows[24], "r24");

    // Filtered unbounded ORDER BY must return all matching rows (13 even rows), not 10.
    let even_rows = server
        .query_text(
            "SELECT id FROM all_vecs \
             WHERE grp = 'even' \
             ORDER BY vector_distance(emb, ARRAY[0.0, 0.0])",
        )
        .await
        .unwrap();
    assert_eq!(
        even_rows.len(),
        13,
        "expected all 13 even rows, got {even_rows:?}"
    );
}
