// SPDX-License-Identifier: BUSL-1.1

//! Side-channel oracle regression tests: RLS must run fail-closed BEFORE `WHERE`.
//!
//! If a `WHERE` predicate such as `1 / (val - 0) = 1` runs on a row hidden by
//! an RLS read policy (`owner = $auth.username`), the division-by-zero error
//! (`SQLSTATE 22012`) acts as an existence/value oracle. These tests verify across
//! Document (schemaless + strict/indexed), KV, Columnar, TimeSeries, Vector,
//! Spatial, and FTS that:
//! 1. Hidden rows (`bob`, `val = 0`) never raise `22012` when queried by `alice`.
//! 2. Visible rows (`bob`, `val = 0`) still raise `22012` when queried by `bob`.

use crate::harness::TestServer;

const PASSWORD: &str = "rls-before-where-oracle-secret";

/// Provision `alice` and `bob` as `readwrite` users and attach an owner read
/// policy on `collection`.
async fn setup_policy_and_users(server: &TestServer, collection: &str) {
    server.create_user("alice", PASSWORD, "readwrite").await;
    server.create_user("bob", PASSWORD, "readwrite").await;
    server
        .exec(&format!(
            "CREATE RLS POLICY {collection}_owner ON {collection} FOR READ \
             USING (owner = $auth.username)"
        ))
        .await
        .unwrap_or_else(|e| panic!("create RLS policy on {collection}: {e}"));
}

/// Run `sql` as `user` and return first-column text cells.
async fn query_col0_as(server: &TestServer, user: &str, sql: &str) -> Result<Vec<String>, String> {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let res = client.simple_query(sql).await;
    let out = match res {
        Ok(msgs) => Ok(msgs
            .into_iter()
            .filter_map(|msg| match msg {
                tokio_postgres::SimpleQueryMessage::Row(row) => {
                    Some(row.get(0).unwrap_or("").to_string())
                }
                _ => None,
            })
            .collect()),
        Err(err) => Err(err
            .as_db_error()
            .map(|db| format!("{} (SQLSTATE {})", db.message(), db.code().code()))
            .unwrap_or_else(|| err.to_string())),
    };
    drop(client);
    handle.abort();
    out
}

/// Assert `alice` receives `expected_alice` without triggering `22012`, while
/// `bob` fails with `SQLSTATE 22012` on the identical query.
async fn assert_rls_suppresses_oracle_for_hidden_only(
    server: &TestServer,
    sql: &str,
    expected_alice: &[&str],
) {
    let alice_rows = query_col0_as(server, "alice", sql)
        .await
        .unwrap_or_else(|e| panic!("alice query `{sql}` must not error on hidden row: {e}"));
    let expected: Vec<String> = expected_alice.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(
        alice_rows, expected,
        "unexpected visible rows for alice on `{sql}`: {alice_rows:?}"
    );

    let bob_err = query_col0_as(server, "bob", sql)
        .await
        .expect_err(&format!("bob query `{sql}` must trigger division by zero"));
    assert!(
        bob_err.contains("22012"),
        "expected SQLSTATE 22012 for bob on `{sql}`, got: {bob_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_schemaless_evaluates_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION doc_sl_oracle WITH (engine='document_schemaless')")
        .await
        .expect("create document_schemaless");
    server
        .exec(
            "INSERT INTO doc_sl_oracle (id, owner, val) VALUES \
             ('r_bob', 'bob', 0), \
             ('r_alice', 'alice', 1)",
        )
        .await
        .expect("seed document_schemaless");
    setup_policy_and_users(&server, "doc_sl_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM doc_sl_oracle WHERE 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict_scan_and_indexed_fetch_evaluate_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION doc_st_oracle \
             (id TEXT PRIMARY KEY, tag TEXT, owner TEXT, val BIGINT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create document_strict");
    server
        .exec("CREATE INDEX idx_doc_st_oracle_tag ON doc_st_oracle (tag)")
        .await
        .expect("create secondary index");
    server
        .exec(
            "INSERT INTO doc_st_oracle (id, tag, owner, val) VALUES \
             ('r_bob', 'hit', 'bob', 0), \
             ('r_alice', 'hit', 'alice', 1)",
        )
        .await
        .expect("seed document_strict");
    setup_policy_and_users(&server, "doc_st_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM doc_st_oracle WHERE 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM doc_st_oracle WHERE tag = 'hit' AND 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_evaluates_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION kv_oracle \
             (id TEXT PRIMARY KEY, owner TEXT, val BIGINT) \
             WITH (engine='kv')",
        )
        .await
        .expect("create kv");
    server
        .exec(
            "INSERT INTO kv_oracle (id, owner, val) VALUES \
             ('r_bob', 'bob', 0), \
             ('r_alice', 'alice', 1)",
        )
        .await
        .expect("seed kv");
    setup_policy_and_users(&server, "kv_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM kv_oracle WHERE 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_scan_and_aggregate_evaluate_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION col_oracle \
             (id TEXT PRIMARY KEY, owner TEXT, val BIGINT) \
             WITH (engine='columnar')",
        )
        .await
        .expect("create columnar");
    server
        .exec(
            "INSERT INTO col_oracle (id, owner, val) VALUES \
             ('r_bob', 'bob', 0), \
             ('r_alice', 'alice', 1)",
        )
        .await
        .expect("seed columnar");
    setup_policy_and_users(&server, "col_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM col_oracle WHERE 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT COUNT(*) FROM col_oracle WHERE 1 / (val - 0) = 1",
        &["1"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_raw_and_aggregate_evaluate_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ts_oracle \
             (ts BIGINT TIME_KEY, id TEXT, owner TEXT, val BIGINT) \
             WITH (engine='timeseries')",
        )
        .await
        .expect("create timeseries");
    server
        .exec(
            "INSERT INTO ts_oracle (ts, id, owner, val) VALUES \
             (1700000000000, 'r_bob', 'bob', 0), \
             (1700000001000, 'r_alice', 'alice', 1)",
        )
        .await
        .expect("seed timeseries");
    setup_policy_and_users(&server, "ts_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM ts_oracle WHERE 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT COUNT(*) FROM ts_oracle WHERE 1 / (val - 0) = 1",
        &["1"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_document_and_primary_evaluate_rls_before_where() {
    let server = TestServer::start().await;

    // Document-backed vector index
    server
        .exec("CREATE COLLECTION vec_doc_oracle WITH (engine='document_schemaless')")
        .await
        .expect("create vec_doc_oracle");
    server
        .exec("CREATE VECTOR INDEX idx_vec_doc_oracle_emb ON vec_doc_oracle METRIC cosine DIM 4")
        .await
        .expect("create vector index");
    server
        .exec(
            "INSERT INTO vec_doc_oracle (id, owner, val, embedding) VALUES \
             ('r_bob', 'bob', 0, ARRAY[0.10, 0.20, 0.30, 0.40]), \
             ('r_alice', 'alice', 1, ARRAY[0.11, 0.21, 0.31, 0.41])",
        )
        .await
        .expect("seed vec_doc_oracle");
    setup_policy_and_users(&server, "vec_doc_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM vec_doc_oracle \
         WHERE 1 / (val - 0) = 1 AND embedding <-> ARRAY[0.1, 0.2, 0.3, 0.4] \
         LIMIT 5",
        &["r_alice"],
    )
    .await;

    // Vector-primary collection
    server
        .exec(
            "CREATE COLLECTION vec_pri_oracle \
             (id STRING PRIMARY KEY, vec VECTOR(3), owner STRING, val BIGINT) \
             WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
        )
        .await
        .expect("create vec_pri_oracle");
    server
        .exec(
            "INSERT INTO vec_pri_oracle (id, vec, owner, val) VALUES \
             ('r_bob', ARRAY[1.0, 0.0, 0.0], 'bob', 0), \
             ('r_alice', ARRAY[0.9, 0.1, 0.0], 'alice', 1)",
        )
        .await
        .expect("seed vec_pri_oracle");
    server
        .exec(
            "CREATE RLS POLICY vec_pri_oracle_owner ON vec_pri_oracle FOR READ \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create vec_pri_oracle RLS policy");

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM vec_pri_oracle \
         WHERE 1 / (val - 0) = 1 AND vec <-> ARRAY[1.0, 0.0, 0.0] \
         LIMIT 5",
        &["r_alice"],
    )
    .await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM vec_pri_oracle \
         WHERE 1 / (val - 0) = 1 \
         ORDER BY vector_distance(vec, ARRAY[1.0, 0.0, 0.0]) \
         LIMIT 5",
        &["r_alice"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_evaluates_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION sp_oracle \
             COLUMNS (id TEXT, owner TEXT, val BIGINT, loc GEOMETRY) \
             WITH (engine='spatial')",
        )
        .await
        .expect("create spatial");
    server
        .exec(
            "INSERT INTO sp_oracle (id, owner, val, loc) VALUES \
             ('r_bob', 'bob', 0, ST_Point(0.01, 0.01))",
        )
        .await
        .expect("seed bob spatial row");
    server
        .exec(
            "INSERT INTO sp_oracle (id, owner, val, loc) VALUES \
             ('r_alice', 'alice', 1, ST_Point(0.02, 0.02))",
        )
        .await
        .expect("seed alice spatial row");
    setup_policy_and_users(&server, "sp_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM sp_oracle \
         WHERE ST_DWithin(loc, ST_Point(0, 0), 100000) AND 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fts_evaluates_rls_before_where() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION fts_oracle \
             (id TEXT PRIMARY KEY, owner TEXT, val BIGINT, body TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create fts collection");
    server
        .exec("CREATE SEARCH INDEX idx_fts_oracle_body ON fts_oracle FIELDS body")
        .await
        .expect("create search index");
    server
        .exec(
            "INSERT INTO fts_oracle (id, owner, val, body) VALUES \
             ('r_bob', 'bob', 0, 'shared needle token'), \
             ('r_alice', 'alice', 1, 'shared needle token')",
        )
        .await
        .expect("seed fts collection");
    setup_policy_and_users(&server, "fts_oracle").await;

    assert_rls_suppresses_oracle_for_hidden_only(
        &server,
        "SELECT id FROM fts_oracle WHERE text_match(body, 'needle') AND 1 / (val - 0) = 1",
        &["r_alice"],
    )
    .await;
}
