// SPDX-License-Identifier: BUSL-1.1

//! SQL three-valued logic for comparisons against NULL.
//!
//! A comparison with a NULL operand is unknown. A WHERE clause keeps only
//! rows whose predicate is true, so an unknown predicate drops the row.
//! `NOT` of unknown stays unknown. Each query runs on the plain filter path
//! and on the expression path, where the left side is a computed value.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The `k` column of every row `sql` returns.
async fn keys(srv: &TestServer, sql: &str) -> Vec<String> {
    rows(srv, sql)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn names(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// A boolean cell as `true` or `false`, and an empty cell as `NULL`.
fn bool_cell(cell: &str) -> &'static str {
    match cell.to_ascii_lowercase().as_str() {
        "t" | "true" => "true",
        "f" | "false" => "false",
        "" => "NULL",
        _ => panic!("not a boolean cell: {cell:?}"),
    }
}

/// `ncs_t` rows (k, a): ('r1', 10), ('r2', NULL), ('r3', 5), and 'r4' with
/// no `a` field.
async fn seed_schemaless(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION ncs_t WITH (engine='document_schemaless')",
            "INSERT INTO ncs_t (id, k, a) VALUES ('r1', 'r1', 10)",
            "INSERT INTO ncs_t (id, k, a) VALUES ('r2', 'r2', NULL)",
            "INSERT INTO ncs_t (id, k, a) VALUES ('r3', 'r3', 5)",
            "INSERT INTO ncs_t (id, k) VALUES ('r4', 'r4')",
        ],
    )
    .await;
}

/// Each WHERE clause and the keys it keeps, ordered by `k`.
const SCHEMALESS_CASES: &[(&str, &[&str])] = &[
    ("a > 6", &["r1"]),
    ("NOT (a > 6)", &["r3"]),
    ("a + 1 > 6", &["r1"]),
    ("NOT (a + 1 > 6)", &["r3"]),
    ("a + 1 > 6 OR k = 'r2'", &["r1", "r2"]),
    ("(a + 1 > 6) IS NULL", &["r2", "r4"]),
    (
        "CASE WHEN a + 1 > 6 THEN 1 ELSE 0 END = 0",
        &["r2", "r3", "r4"],
    ),
    ("a + 0 IN (10, NULL)", &["r1"]),
    ("a + 0 NOT IN (10, NULL)", &[]),
    ("a + 0 BETWEEN 1 AND 20", &["r1", "r3"]),
    ("coalesce(a, 0) + 1 > 6", &["r1"]),
];

/// The strict-collection WHERE clauses and the keys each keeps.
const STRICT_CASES: &[(&str, &[&str])] = &[
    ("a > 6", &["r1"]),
    ("NOT (a > 6)", &["r3"]),
    ("a + 1 > 6", &["r1"]),
    ("NOT (a + 1 > 6)", &["r3"]),
    ("a + 0 NOT IN (10, NULL)", &[]),
    ("(a + 1 > 6) IS NULL", &["r2", "r4"]),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn where_drops_rows_whose_predicate_is_null() {
    let srv = TestServer::start().await;
    seed_schemaless(&srv).await;

    for (predicate, want) in SCHEMALESS_CASES {
        let sql = format!("SELECT k FROM ncs_t WHERE {predicate} ORDER BY k");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn projected_comparison_with_null_is_null() {
    let srv = TestServer::start().await;
    seed_schemaless(&srv).await;

    let sql = "SELECT k, a + 1 > 6 AS b FROM ncs_t ORDER BY k";
    let got: Vec<(String, &str)> = rows(&srv, sql)
        .await
        .iter()
        .map(|row| (row[0].clone(), bool_cell(&row[1])))
        .collect();
    assert_eq!(
        got,
        vec![
            ("r1".to_string(), "true"),
            ("r2".to_string(), "NULL"),
            ("r3".to_string(), "false"),
            ("r4".to_string(), "NULL"),
        ],
        "{sql}"
    );
}

/// ORDER BY keeps PostgreSQL's NULL placement: NULLs sort last ascending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_places_nulls_last() {
    let srv = TestServer::start().await;
    seed_schemaless(&srv).await;

    let sql = "SELECT k FROM ncs_t ORDER BY a, k";
    assert_eq!(
        keys(&srv, sql).await,
        names(&["r3", "r1", "r2", "r4"]),
        "{sql}"
    );
}

/// A strict collection stores the missing `a` of 'r4' as NULL. Its rows
/// answer the same as the schemaless rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_collection_drops_null_predicates() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION ncs_s (k TEXT PRIMARY KEY, a INT) \
             WITH (engine='document_strict')",
            "INSERT INTO ncs_s (k, a) VALUES ('r1', 10)",
            "INSERT INTO ncs_s (k, a) VALUES ('r2', NULL)",
            "INSERT INTO ncs_s (k, a) VALUES ('r3', 5)",
            "INSERT INTO ncs_s (k) VALUES ('r4')",
        ],
    )
    .await;

    for (predicate, want) in STRICT_CASES {
        let sql = format!("SELECT k FROM ncs_s WHERE {predicate} ORDER BY k");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
}

/// The `<>` and `NOT IN` clauses every engine case runs over a value column
/// `v` holding 10, NULL, 5 and an omitted value. Only the row holding 10
/// passes each one, except a `NOT IN` list holding NULL, which passes none.
const ENGINE_CASES: &[(&str, &[&str])] = &[
    ("v <> 5", &["r1"]),
    ("v NOT IN (5)", &["r1"]),
    ("v NOT IN (5, NULL)", &[]),
    ("v + 0 <> 5", &["r1"]),
    ("NOT (v = 5)", &["r1"]),
];

/// Run every [`ENGINE_CASES`] clause as `SELECT {key} FROM {collection}
/// WHERE ... ORDER BY {order}`.
async fn check_engine_cases(srv: &TestServer, collection: &str, key: &str, order: &str) {
    for (predicate, want) in ENGINE_CASES {
        let sql = format!("SELECT {key} FROM {collection} WHERE {predicate} ORDER BY {order}");
        assert_eq!(keys(srv, &sql).await, names(want), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_null_value_fails_ne_and_not_in() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION ncs_col COLUMNS (id TEXT, v BIGINT) WITH (engine='columnar')",
            "INSERT INTO ncs_col (id, v) VALUES ('r1', 10)",
            "INSERT INTO ncs_col (id, v) VALUES ('r2', NULL)",
            "INSERT INTO ncs_col (id, v) VALUES ('r3', 5)",
            "INSERT INTO ncs_col (id) VALUES ('r4')",
        ],
    )
    .await;
    check_engine_cases(&srv, "ncs_col", "id", "id").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_null_value_fails_ne_and_not_in() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION ncs_kv (key TEXT PRIMARY KEY, v INT) WITH (engine='kv')",
            "INSERT INTO ncs_kv (key, v) VALUES ('r1', 10)",
            "INSERT INTO ncs_kv (key, v) VALUES ('r2', NULL)",
            "INSERT INTO ncs_kv (key, v) VALUES ('r3', 5)",
            "INSERT INTO ncs_kv (key) VALUES ('r4')",
        ],
    )
    .await;
    check_engine_cases(&srv, "ncs_kv", "key", "key").await;
}

/// A timeseries integer column refuses NULL, so the NULL value column is a
/// float. A NULL text tag runs the same clauses on the symbol path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_null_value_fails_ne_and_not_in() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION ncs_ts (ts BIGINT TIME_KEY, k TEXT, t TEXT, v FLOAT) \
             WITH (engine='timeseries')",
            "INSERT INTO ncs_ts (ts, k, t, v) VALUES (1000, 'r1', 'a', 10)",
            "INSERT INTO ncs_ts (ts, k, t, v) VALUES (2000, 'r2', NULL, NULL)",
            "INSERT INTO ncs_ts (ts, k, t, v) VALUES (3000, 'r3', 'x', 5)",
            "INSERT INTO ncs_ts (ts, k) VALUES (4000, 'r4')",
        ],
    )
    .await;
    check_engine_cases(&srv, "ncs_ts", "k", "ts").await;

    for (predicate, want) in [
        ("t <> 'x'", &["r1"][..]),
        ("t NOT IN ('x')", &["r1"][..]),
        ("t <> 'absent'", &["r1", "r3"][..]),
        ("t NOT IN ('absent')", &["r1", "r3"][..]),
    ] {
        let sql = format!("SELECT k FROM ncs_ts WHERE {predicate} ORDER BY ts");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
}
