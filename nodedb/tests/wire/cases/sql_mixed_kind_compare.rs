// SPDX-License-Identifier: BUSL-1.1

//! Comparisons over a schemaless field whose rows hold values of different
//! kinds.
//!
//! A pair of kinds that cannot compare makes every comparison operator
//! NULL, so neither a predicate nor its NOT form keeps the row. A bool
//! compares only with a bool. Two strings compare as text. A string reads
//! as a number against a number. Each predicate runs in a shape the plain
//! filter path takes and in a NOT shape the expression path takes, and both
//! give one answer.

use crate::harness::TestServer;

const COLLECTION: &str = "mkc_docs";

/// The rows `sql` returns, each as its column texts.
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

/// A schemaless collection of three rows:
///
/// - `r1`: `age` is the text `'abc'`, `flag` the bool `true`, `n` the text
///   `'10'`.
/// - `r2`: `age` is `7`, `flag` the bool `false`, `n` the number `3`.
/// - `r3`: `age` is `3`, `flag` the number `1`, `n` the text `'2'`.
async fn seeded() -> TestServer {
    let srv = TestServer::start().await;
    for sql in [
        format!("CREATE COLLECTION {COLLECTION} WITH (engine='document_schemaless')"),
        format!("INSERT INTO {COLLECTION} (id, age, flag, n) VALUES ('r1', 'abc', true, '10')"),
        format!("INSERT INTO {COLLECTION} (id, age, flag, n) VALUES ('r2', 7, false, 3)"),
        format!("INSERT INTO {COLLECTION} (id, age, flag, n) VALUES ('r3', 3, 1, '2')"),
    ] {
        srv.exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    srv
}

/// Every WHERE in `cases` keeps exactly the listed row ids.
async fn check(srv: &TestServer, cases: &[(&str, &[&str])]) {
    for (predicate, want) in cases {
        let sql = format!("SELECT id FROM {COLLECTION} WHERE {predicate} ORDER BY id");
        assert_eq!(keys(srv, &sql).await, names(want), "{sql}");
    }
}

/// Text that reads as no number has no order against a number, under the
/// predicate and under its NOT form.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_against_a_number_is_null_both_ways() {
    let srv = seeded().await;
    check(
        &srv,
        &[
            ("age > 5", &["r2"][..]),
            ("NOT (age <= 5)", &["r2"][..]),
            ("age <= 5", &["r3"][..]),
            ("NOT (age > 5)", &["r3"][..]),
            ("age <> 5", &["r2", "r3"][..]),
            ("NOT (age = 5)", &["r2", "r3"][..]),
        ],
    )
    .await;
}

/// A bool compares only with a bool, never with the number 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bool_is_not_a_number() {
    let srv = seeded().await;
    check(
        &srv,
        &[
            ("flag = 1", &["r3"][..]),
            ("NOT (flag <> 1)", &["r3"][..]),
            ("flag <> 1", &[][..]),
            ("NOT (flag = 1)", &[][..]),
            ("flag = true", &["r1"][..]),
            ("NOT (flag <> true)", &["r1"][..]),
        ],
    )
    .await;
}

/// Two strings compare as text, so `'10' < '9'`. A string against a number
/// reads as the number.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_strings_compare_as_text() {
    let srv = seeded().await;
    assert_eq!(
        rows(&srv, "SELECT '10' > '9', '10' < '9'").await,
        vec![names(&["f", "t"])]
    );
    check(
        &srv,
        &[
            ("n < '9'", &["r1", "r2", "r3"][..]),
            ("NOT (n >= '9')", &["r1", "r2", "r3"][..]),
            ("n > 9", &["r1"][..]),
            ("NOT (n <= 9)", &["r1"][..]),
        ],
    )
    .await;
}

/// `IN`, `NOT IN` and `NOT (IN)` treat an incomparable element as NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_lists_treat_an_incomparable_element_as_null() {
    let srv = seeded().await;
    check(
        &srv,
        &[
            ("age IN (7, 'abc')", &["r1", "r2"][..]),
            ("age NOT IN (7)", &["r3"][..]),
            ("NOT (age IN (7))", &["r3"][..]),
            ("flag IN (1, 2)", &["r3"][..]),
            ("flag NOT IN (2)", &["r3"][..]),
        ],
    )
    .await;
}

/// `BETWEEN` and `NOT BETWEEN` both drop a row whose value cannot compare.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn between_drops_an_incomparable_row_both_ways() {
    let srv = seeded().await;
    check(
        &srv,
        &[
            ("age BETWEEN 1 AND 10", &["r2", "r3"][..]),
            ("age NOT BETWEEN 4 AND 10", &["r3"][..]),
            ("NOT (age BETWEEN 4 AND 10)", &["r3"][..]),
        ],
    )
    .await;
}

/// `IS DISTINCT FROM` is true for a pair that cannot compare, and never
/// NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incomparable_pair_is_distinct() {
    let srv = seeded().await;
    let sql = format!(
        "SELECT id, flag IS DISTINCT FROM 1, age IS NOT DISTINCT FROM 'abc' \
         FROM {COLLECTION} ORDER BY id"
    );
    assert_eq!(
        rows(&srv, &sql).await,
        vec![
            names(&["r1", "t", "t"]),
            names(&["r2", "t", "f"]),
            names(&["r3", "f", "f"]),
        ],
        "{sql}"
    );
    check(
        &srv,
        &[
            ("age IS DISTINCT FROM 'abc'", &["r2", "r3"][..]),
            ("flag IS NOT DISTINCT FROM 1", &["r3"][..]),
        ],
    )
    .await;
}

/// Two arrays compare element by element, as in PostgreSQL. An array does
/// not compare with a scalar.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arrays_compare_element_by_element() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION mkc_arrays WITH (engine='document_schemaless')",
        "INSERT INTO mkc_arrays { id: 'a1', tags: [1, 2] }",
        "INSERT INTO mkc_arrays { id: 'a2', tags: [1, 3] }",
        "INSERT INTO mkc_arrays { id: 'a3', tags: 1 }",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (predicate, want) in [
        ("tags = ARRAY[1, 2]", &["a1"][..]),
        ("NOT (tags <> ARRAY[1, 2])", &["a1"][..]),
        ("tags <> ARRAY[1, 2]", &["a2"][..]),
        ("tags < ARRAY[1, 3]", &["a1"][..]),
        ("tags > ARRAY[1, 2, 0]", &["a2"][..]),
    ] {
        let sql = format!("SELECT id FROM mkc_arrays WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
    assert_eq!(
        rows(
            &srv,
            "SELECT ARRAY[1, 2] = ARRAY[1, 2], ARRAY[1, 2] < ARRAY[1, 3]"
        )
        .await,
        vec![names(&["t", "t"])]
    );
}
