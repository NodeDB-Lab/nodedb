// SPDX-License-Identifier: BUSL-1.1

//! Null-safe comparison and boolean tests, as in PostgreSQL.
//!
//! `IS [NOT] DISTINCT FROM` treats NULL as a value, so it is never NULL.
//! `IS [NOT] TRUE`, `IS [NOT] FALSE` and `IS [NOT] UNKNOWN` are never NULL
//! either. A non-boolean operand of a boolean test is SQLSTATE `42804`.
//! Each WHERE runs over a document, a strict and a columnar collection, on
//! the plain filter path and on the expression path.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The rows `sql` returns, each as its column texts. NULL reads as "".
async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The first column of every row `sql` returns.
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

/// `cells` as one expected row.
fn row(cells: &[&str]) -> Vec<Vec<String>> {
    vec![cells.iter().map(|c| (*c).to_string()).collect()]
}

/// The SQLSTATE `sql` fails with.
async fn sqlstate(srv: &TestServer, sql: &str) -> String {
    let err = srv
        .client
        .simple_query(sql)
        .await
        .expect_err("statement must fail");
    err.as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| panic!("{sql}: no SQLSTATE on {err}"))
}

/// The wire type of each column `sql` describes.
async fn column_types(srv: &TestServer, sql: &str) -> Vec<Type> {
    let statement = srv
        .client
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: prepare: {e}"));
    statement
        .columns()
        .iter()
        .map(|c| c.type_().clone())
        .collect()
}

/// Every collection holds rows (key, a, b): ('k1', 1, 1), ('k2', 1, 2),
/// ('k3', NULL, 1), ('k4', NULL, NULL), and 'k5' with `a` 1 and no `b`.
/// Each WHERE clause and the keys it keeps, in key order.
const WHERE_CASES: &[(&str, &[&str])] = &[
    ("a IS DISTINCT FROM b", &["k2", "k3", "k5"]),
    ("a IS NOT DISTINCT FROM b", &["k1", "k4"]),
    ("a IS DISTINCT FROM 1", &["k3", "k4"]),
    ("a IS NOT DISTINCT FROM 1", &["k1", "k2", "k5"]),
    ("a IS NOT DISTINCT FROM NULL", &["k3", "k4"]),
    ("a IS DISTINCT FROM NULL", &["k1", "k2", "k5"]),
    ("1 IS DISTINCT FROM a", &["k3", "k4"]),
    ("NOT (a IS DISTINCT FROM b)", &["k1", "k4"]),
    ("a + 0 IS NOT DISTINCT FROM b", &["k1", "k4"]),
    ("a + 0 IS DISTINCT FROM b + 0", &["k2", "k3", "k5"]),
    ("b IS DISTINCT FROM 2 AND a IS NOT NULL", &["k1", "k5"]),
];

/// Run every [`WHERE_CASES`] clause as `SELECT {key} FROM {collection}
/// WHERE ... ORDER BY {key}`.
async fn check_where_cases(srv: &TestServer, collection: &str, key: &str) {
    for (predicate, want) in WHERE_CASES {
        let sql = format!("SELECT {key} FROM {collection} WHERE {predicate} ORDER BY {key}");
        assert_eq!(keys(srv, &sql).await, names(want), "{sql}");
    }
}

/// The five seed rows as INSERT statements into `collection`, keyed by
/// `key`.
fn seed_rows(collection: &str, key: &str) -> Vec<String> {
    vec![
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k1', 1, 1)"),
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k2', 1, 2)"),
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k3', NULL, 1)"),
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k4', NULL, NULL)"),
        format!("INSERT INTO {collection} ({key}, a) VALUES ('k5', 1)"),
    ]
}

async fn seed(srv: &TestServer, create: &str, collection: &str, key: &str) {
    exec_all(srv, &[create]).await;
    for sql in seed_rows(collection, key) {
        srv.exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The full truth tables of both operators, NULL against NULL included.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn from_less_truth_tables() {
    let srv = TestServer::start().await;

    let sql = "SELECT 1 IS DISTINCT FROM 1, 1 IS DISTINCT FROM 2, \
               1 IS DISTINCT FROM NULL, NULL IS DISTINCT FROM 1, \
               NULL IS DISTINCT FROM NULL";
    assert_eq!(
        rows(&srv, sql).await,
        row(&["f", "t", "t", "t", "f"]),
        "{sql}"
    );
    assert_eq!(column_types(&srv, sql).await, [Type::BOOL; 5], "{sql}");

    let sql = "SELECT 1 IS NOT DISTINCT FROM 1, 1 IS NOT DISTINCT FROM 2, \
               1 IS NOT DISTINCT FROM NULL, NULL IS NOT DISTINCT FROM 1, \
               NULL IS NOT DISTINCT FROM NULL";
    assert_eq!(
        rows(&srv, sql).await,
        row(&["t", "f", "f", "f", "t"]),
        "{sql}"
    );
    assert_eq!(column_types(&srv, sql).await, [Type::BOOL; 5], "{sql}");

    let sql = "SELECT 'a' IS DISTINCT FROM 'a', 'a' IS DISTINCT FROM 'b', \
               (1 = NULL) IS NOT DISTINCT FROM NULL";
    assert_eq!(rows(&srv, sql).await, row(&["f", "t", "t"]), "{sql}");
}

/// A constant WHERE folds the operator at plan time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn from_less_where_folds_null_safely() {
    let srv = TestServer::start().await;

    assert_eq!(
        rows(&srv, "SELECT 1 AS one WHERE NULL IS NOT DISTINCT FROM NULL").await,
        row(&["1"])
    );
    assert!(
        rows(&srv, "SELECT 1 AS one WHERE NULL IS DISTINCT FROM NULL")
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_where_compares_null_safely() {
    let srv = TestServer::start().await;
    seed(
        &srv,
        "CREATE COLLECTION nsc_doc WITH (engine='document_schemaless')",
        "nsc_doc",
        "id",
    )
    .await;
    check_where_cases(&srv, "nsc_doc", "id").await;

    let sql = "SELECT id, a IS DISTINCT FROM b AS d FROM nsc_doc ORDER BY id";
    let got: Vec<(String, String)> = rows(&srv, sql)
        .await
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    let want: Vec<(String, String)> = [
        ("k1", "f"),
        ("k2", "t"),
        ("k3", "t"),
        ("k4", "f"),
        ("k5", "t"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    assert_eq!(got, want, "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_where_compares_null_safely() {
    let srv = TestServer::start().await;
    seed(
        &srv,
        "CREATE COLLECTION nsc_strict (k TEXT PRIMARY KEY, a INT, b INT) \
         WITH (engine='document_strict')",
        "nsc_strict",
        "k",
    )
    .await;
    check_where_cases(&srv, "nsc_strict", "k").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_where_compares_null_safely() {
    let srv = TestServer::start().await;
    seed(
        &srv,
        "CREATE COLLECTION nsc_col COLUMNS (id TEXT, a BIGINT, b BIGINT) \
         WITH (engine='columnar')",
        "nsc_col",
        "id",
    )
    .await;
    check_where_cases(&srv, "nsc_col", "id").await;
}

/// Boolean tests over a true, a false and a NULL row, and over constants.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boolean_tests_are_never_null() {
    let srv = TestServer::start().await;

    let sql = "SELECT NULL IS TRUE, NULL IS NOT TRUE, NULL IS FALSE, \
               NULL IS NOT FALSE, NULL IS UNKNOWN, NULL IS NOT UNKNOWN";
    assert_eq!(
        rows(&srv, sql).await,
        row(&["f", "t", "f", "t", "t", "f"]),
        "{sql}"
    );
    assert_eq!(column_types(&srv, sql).await, [Type::BOOL; 6], "{sql}");

    let sql = "SELECT true IS TRUE, true IS NOT TRUE, false IS FALSE, \
               false IS NOT FALSE, (1 = NULL) IS UNKNOWN, true IS UNKNOWN, 't' IS TRUE";
    assert_eq!(
        rows(&srv, sql).await,
        row(&["t", "f", "t", "f", "t", "f", "t"]),
        "{sql}"
    );

    exec_all(
        &srv,
        &[
            "CREATE COLLECTION nsc_flags (k TEXT PRIMARY KEY, f BOOL) \
             WITH (engine='document_strict')",
            "INSERT INTO nsc_flags (k, f) VALUES ('t1', true)",
            "INSERT INTO nsc_flags (k, f) VALUES ('t2', false)",
            "INSERT INTO nsc_flags (k, f) VALUES ('t3', NULL)",
        ],
    )
    .await;
    for (predicate, want) in [
        ("f IS TRUE", &["t1"][..]),
        ("f IS NOT TRUE", &["t2", "t3"][..]),
        ("f IS FALSE", &["t2"][..]),
        ("f IS NOT FALSE", &["t1", "t3"][..]),
        ("f IS UNKNOWN", &["t3"][..]),
        ("f IS NOT UNKNOWN", &["t1", "t2"][..]),
        ("NOT (f IS TRUE)", &["t2", "t3"][..]),
    ] {
        let sql = format!("SELECT k FROM nsc_flags WHERE {predicate} ORDER BY k");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
}

/// A non-boolean operand of a boolean test is `42804`, a constant or a
/// declared column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_boolean_boolean_test_is_42804() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &["CREATE COLLECTION nsc_typed (k TEXT PRIMARY KEY, n INT) \
           WITH (engine='document_strict')"],
    )
    .await;

    for sql in [
        "SELECT 1 IS TRUE",
        "SELECT 1 IS NOT FALSE",
        "SELECT 1.5 IS UNKNOWN",
        "SELECT k FROM nsc_typed WHERE n IS TRUE",
    ] {
        assert_eq!(sqlstate(&srv, sql).await, "42804", "{sql}");
    }
    let err = srv
        .client
        .simple_query("SELECT 1 IS TRUE")
        .await
        .expect_err("a non-boolean IS TRUE fails");
    let message = err.as_db_error().map(|db| db.message().to_string());
    assert_eq!(
        message.as_deref(),
        Some("argument of IS TRUE must be type boolean, not type integer")
    );
}

/// `IS NOT DISTINCT FROM` in a join ON matches NULL keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_on_is_not_distinct_from_matches_null_keys() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION nsc_l WITH (engine='document_schemaless')",
            "CREATE COLLECTION nsc_r WITH (engine='document_schemaless')",
            "INSERT INTO nsc_l (id, ln, k) VALUES ('l1', 'l1', 1)",
            "INSERT INTO nsc_l (id, ln, k) VALUES ('l2', 'l2', NULL)",
            "INSERT INTO nsc_l (id, ln, k) VALUES ('l3', 'l3', 2)",
            "INSERT INTO nsc_r (id, rn, k) VALUES ('r1', 'r1', 1)",
            "INSERT INTO nsc_r (id, rn, k) VALUES ('r2', 'r2', NULL)",
            "INSERT INTO nsc_r (id, rn, k) VALUES ('r3', 'r3', 3)",
        ],
    )
    .await;

    let sql = "SELECT nsc_l.ln, nsc_r.rn FROM nsc_l \
               JOIN nsc_r ON nsc_l.k IS NOT DISTINCT FROM nsc_r.k \
               ORDER BY nsc_l.ln";
    assert_eq!(
        rows(&srv, sql).await,
        vec![names(&["l1", "r1"]), names(&["l2", "r2"])],
        "{sql}"
    );

    let sql = "SELECT nsc_l.ln, nsc_r.rn FROM nsc_l \
               JOIN nsc_r ON nsc_l.k = nsc_r.k ORDER BY nsc_l.ln";
    assert_eq!(rows(&srv, sql).await, vec![names(&["l1", "r1"])], "{sql}");
}

/// A volatile operand runs once: `currval` shows one `nextval` step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volatile_operand_runs_once() {
    let srv = TestServer::start().await;
    exec_all(&srv, &["CREATE SEQUENCE nsc_seq"]).await;

    assert_eq!(
        rows(&srv, "SELECT nextval('nsc_seq') IS DISTINCT FROM 0").await,
        row(&["t"])
    );
    assert_eq!(rows(&srv, "SELECT currval('nsc_seq')").await, row(&["1"]));

    assert_eq!(
        rows(&srv, "SELECT nextval('nsc_seq') IS NOT DISTINCT FROM 2").await,
        row(&["t"])
    );
    assert_eq!(rows(&srv, "SELECT currval('nsc_seq')").await, row(&["2"]));
}
