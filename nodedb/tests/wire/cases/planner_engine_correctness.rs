// SPDX-License-Identifier: BUSL-1.1

//! Wire-level end-to-end coverage for planner, DDL, executor, and storage fixes.

use std::collections::HashSet;
use std::time::Duration;

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, stmts: &[&str]) {
    for sql in stmts {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_single_pk_rejects_null_and_allows_literal_null_text() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION col_pk_null (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')")
        .await
        .expect("create columnar");
    srv.exec("INSERT INTO col_pk_null (id, v) VALUES ('Null', 42)")
        .await
        .expect("literal 'Null' string PK is allowed");
    srv.expect_error("INSERT INTO col_pk_null (id, v) VALUES (NULL, 99)", "23502")
        .await;

    let rows = srv
        .query_rows("SELECT id, v FROM col_pk_null")
        .await
        .expect("select");
    assert_eq!(rows, vec![vec!["Null".to_string(), "42".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn point_get_preserves_offset_limit_zero_and_window_functions() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pg_items (id INT PRIMARY KEY, v INT) WITH (engine='document_strict')",
            "INSERT INTO pg_items (id, v) VALUES (1, 10)",
        ],
    )
    .await;

    let offset_rows = srv
        .query_rows("SELECT id, v FROM pg_items WHERE id = 1 OFFSET 1")
        .await
        .expect("offset 1");
    assert!(
        offset_rows.is_empty(),
        "OFFSET 1 must return empty: {offset_rows:?}"
    );

    let limit_zero = srv
        .query_rows("SELECT id, v FROM pg_items WHERE id = 1 LIMIT 0")
        .await
        .expect("limit 0");
    assert!(
        limit_zero.is_empty(),
        "LIMIT 0 must return empty: {limit_zero:?}"
    );

    let win_rows = srv
        .query_rows("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM pg_items WHERE id = 1")
        .await
        .expect("window over PK predicate");
    assert_eq!(win_rows, vec![vec!["1".to_string(), "1".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_same_side_equality_in_on_acts_as_filter() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION j_left (id INT PRIMARY KEY, u INT, v INT) WITH (engine='document_strict')",
            "CREATE COLLECTION j_right (rid INT PRIMARY KEY, lid INT, u INT, v INT) WITH (engine='document_strict')",
            "INSERT INTO j_left (id, u, v) VALUES (1, 5, 5), (2, 5, 5)",
            "INSERT INTO j_right (rid, lid, u, v) VALUES (10, 1, 7, 7), (20, 2, 7, 8)",
        ],
    )
    .await;

    let inner = srv
        .query_rows(
            "SELECT j_left.id, j_right.rid FROM j_left JOIN j_right \
             ON j_left.id = j_right.lid AND j_right.u = j_right.v ORDER BY j_left.id",
        )
        .await
        .expect("inner join");
    assert_eq!(inner, vec![vec!["1".to_string(), "10".to_string()]]);

    let left = srv
        .query_rows(
            "SELECT j_left.id, j_right.rid FROM j_left LEFT JOIN j_right \
             ON j_left.id = j_right.lid AND j_right.u = j_right.v ORDER BY j_left.id",
        )
        .await
        .expect("left join");
    assert_eq!(
        left,
        vec![
            vec!["1".to_string(), "10".to_string()],
            vec!["2".to_string(), String::new()],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_refuses_bitemporal_and_supports_geometry_first_predicates() {
    let srv = TestServer::start().await;
    srv.expect_error(
        "CREATE COLLECTION sp_bi (id TEXT, loc GEOMETRY) WITH (engine='spatial', bitemporal=true)",
        "bitemporal",
    )
    .await;
    srv.expect_error(
        "CREATE COLLECTION sp_bi2 (id TEXT, loc GEOMETRY) WITH (engine='spatial') BITEMPORAL",
        "bitemporal",
    )
    .await;

    exec_all(
        &srv,
        &[
            "CREATE COLLECTION sp_places (id TEXT PRIMARY KEY, loc GEOMETRY) WITH (engine='spatial')",
            "INSERT INTO sp_places (id, loc) VALUES ('inside', ST_Point(5.0, 5.0))",
            "INSERT INTO sp_places (id, loc) VALUES ('outside', ST_Point(25.0, 25.0))",
        ],
    )
    .await;

    let hits = srv
        .query_text(
            "SELECT id FROM sp_places \
             WHERE ST_Contains('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))', loc)",
        )
        .await
        .expect("geometry-first ST_Contains");
    assert_eq!(hits, vec!["inside".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_not_null_preserved_and_returns_23502() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION gen_nn (id INT PRIMARY KEY, a INT, \
             gen_val INT NOT NULL GENERATED ALWAYS AS (a * 2) STORED) WITH (engine='document_strict')",
            "INSERT INTO gen_nn (id, a) VALUES (1, 5)",
            "CREATE COLLECTION strict_nn (id INT PRIMARY KEY, req INT NOT NULL) WITH (engine='document_strict')",
        ],
    )
    .await;

    srv.expect_error("INSERT INTO gen_nn (id, a) VALUES (2, NULL)", "23502")
        .await;
    srv.expect_error("INSERT INTO strict_nn (id, req) VALUES (1, NULL)", "23502")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn correlated_empty_group_division_by_zero_evaluates_at_runtime() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION cg_outer (id INT PRIMARY KEY) WITH (engine='document_strict')",
            "CREATE COLLECTION cg_inner (k INT PRIMARY KEY, oid INT) WITH (engine='document_strict')",
            "INSERT INTO cg_outer (id) VALUES (1)",
            "INSERT INTO cg_inner (k, oid) VALUES (10, 1)",
        ],
    )
    .await;

    let ok_rows = srv
        .query_rows(
            "SELECT id, (SELECT 10 / count(*) FROM cg_inner WHERE cg_inner.oid = cg_outer.id) FROM cg_outer",
        )
        .await
        .expect("populated inner group evaluates without error");
    assert_eq!(ok_rows, vec![vec!["1".to_string(), "10".to_string()]]);

    srv.exec("INSERT INTO cg_outer (id) VALUES (2)")
        .await
        .expect("insert outer row with empty group");
    srv.expect_error(
        "SELECT id, (SELECT 10 / count(*) FROM cg_inner WHERE cg_inner.oid = cg_outer.id) FROM cg_outer",
        "22012",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_output_alias_preserves_distinct_columns() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION dup_alias (id INT PRIMARY KEY, a TEXT, b TEXT) WITH (engine='document_strict')",
            "INSERT INTO dup_alias (id, a, b) VALUES (1, 'left', 'right')",
        ],
    )
    .await;

    let names = srv
        .query_column_names("SELECT a AS x, b AS x FROM dup_alias")
        .await
        .expect("column names");
    assert_eq!(names, vec!["x".to_string(), "x".to_string()]);

    let rows = srv
        .query_rows("SELECT a AS x, b AS x FROM dup_alias")
        .await
        .expect("duplicate alias rows");
    assert_eq!(rows, vec![vec!["left".to_string(), "right".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heterogeneous_schemaless_returning_star_unions_all_keys() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION ret_het",
            "INSERT INTO ret_het { id: 'r1', alpha: 1 }",
            "INSERT INTO ret_het { id: 'r2', beta: 'two', zeta: true }",
        ],
    )
    .await;

    let rows = srv
        .query_named_rows("UPDATE ret_het SET seen = 1 RETURNING *")
        .await
        .expect("heterogeneous RETURNING *");
    assert_eq!(rows.len(), 2);
    for col in ["id", "alpha", "beta", "zeta", "seen"] {
        assert!(
            rows[0].contains_key(col) && rows[1].contains_key(col),
            "missing column '{col}' across heterogeneous rows: {rows:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn weighted_pick_enforces_kv_and_samples_skewed_without_replacement() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION wp_doc (id TEXT PRIMARY KEY, w INT) WITH (engine='document_strict')",
            "CREATE COLLECTION wp_kv (id TEXT PRIMARY KEY, w FLOAT) WITH (engine='kv')",
            "INSERT INTO wp_kv (id, w) VALUES ('zero', 0.0), ('low', 1.0), ('mid', 100.0), ('high', 10000.0)",
        ],
    )
    .await;

    srv.expect_error(
        "SELECT * FROM WEIGHTED_PICK('wp_doc', weight => 'w', count => 1)",
        "0A000",
    )
    .await;

    let picks = srv
        .query_named_rows(
            "SELECT * FROM WEIGHTED_PICK('wp_kv', weight => 'w', count => 3, SEED => 'es-check')",
        )
        .await
        .expect("weighted pick without replacement > n/2");
    let keys: Vec<&str> = picks
        .iter()
        .filter_map(|r| r.get("key").map(String::as_str))
        .collect();
    assert_eq!(keys.len(), 3, "expected 3 positive-weight picks: {picks:?}");
    assert!(
        !keys.contains(&"zero"),
        "zero-weight item must be skipped: {keys:?}"
    );
    let unique: HashSet<&str> = keys.iter().copied().collect();
    assert_eq!(
        unique.len(),
        3,
        "picks without replacement must be distinct: {keys:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_agg_validates_source_schema_and_counts_distinct_non_numeric() {
    let srv = TestServer::start_with_timeseries_memtable_budget(1).await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION ts_cd (ts BIGINT TIME_KEY, host TEXT, ok BOOL, uid UUID, v FLOAT) \
             WITH (engine='timeseries')",
        ],
    )
    .await;

    srv.expect_error(
        "CREATE CONTINUOUS AGGREGATE bad_col ON ts_cd BUCKET '1m' AGGREGATE SUM(missing_col)",
        "42703",
    )
    .await;
    srv.expect_error(
        "CREATE CONTINUOUS AGGREGATE bad_gb ON ts_cd BUCKET '1m' AGGREGATE COUNT(*) GROUP BY missing_gb",
        "42703",
    )
    .await;
    srv.expect_error(
        "CREATE CONTINUOUS AGGREGATE bad_wild ON ts_cd BUCKET '1m' AGGREGATE SUM(*)",
        "42601",
    )
    .await;
    srv.expect_error(
        "CREATE CONTINUOUS AGGREGATE bad_ty ON ts_cd BUCKET '1m' AGGREGATE SUM(host)",
        "42804",
    )
    .await;

    srv.exec(
        "CREATE CONTINUOUS AGGREGATE ts_cd_view ON ts_cd BUCKET '1m' \
         AGGREGATE count_distinct(host) AS hosts, count_distinct(ok) AS flags, \
         count_distinct(uid) AS uids, SUM(v) AS total",
    )
    .await
    .expect("valid continuous aggregate with non-numeric count_distinct");

    exec_all(
        &srv,
        &[
            "INSERT INTO ts_cd (ts, host, ok, uid, v) VALUES (1000, 'a', true, '550e8400-e29b-41d4-a716-446655440001', 1.0)",
            "INSERT INTO ts_cd (ts, host, ok, uid, v) VALUES (2000, 'a', false, '550e8400-e29b-41d4-a716-446655440001', 2.0)",
            "INSERT INTO ts_cd (ts, host, ok, uid, v) VALUES (3000, 'b', true, '550e8400-e29b-41d4-a716-446655440002', 3.0)",
        ],
    )
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let rows = loop {
        let r = srv
            .query_rows("SELECT hosts, flags, uids FROM ts_cd_view")
            .await
            .expect("query continuous aggregate");
        if !r.is_empty() || tokio::time::Instant::now() >= deadline {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        rows,
        vec![vec!["2".to_string(), "2".to_string(), "2".to_string()]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_string_vector_in_txn_overlay_ranks_in_vector_search() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION vec_str_ov",
            "CREATE VECTOR INDEX idx_vec_str_ov ON vec_str_ov METRIC l2 DIM 3",
            "INSERT INTO vec_str_ov (id, embedding) VALUES ('far', ARRAY[10.0, 10.0, 10.0])",
            "BEGIN",
            "INSERT INTO vec_str_ov (id, embedding) VALUES ('near_str', '[0.0, 0.0, 0.1]')",
        ],
    )
    .await;

    let ranked = srv
        .query_text(
            "SELECT id FROM vec_str_ov ORDER BY vector_distance(embedding, ARRAY[0.0, 0.0, 0.0]) LIMIT 2",
        )
        .await
        .expect("vector overlay search");
    assert_eq!(ranked, vec!["near_str".to_string(), "far".to_string()]);
    srv.exec("ROLLBACK").await.expect("rollback");
}
