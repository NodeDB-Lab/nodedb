// SPDX-License-Identifier: BUSL-1.1

//! Each branch of a set operation evaluates its own Control-Plane entries.
//!
//! A document branch evaluates a computed entry beside a star on the Control
//! Plane, as does a branch that calls a sequence accessor. Each branch's
//! rows carry that branch's values, and `UNION`, `INTERSECT` and `EXCEPT`
//! compare them.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The rows of `sql`, sorted so branch order does not matter.
async fn sorted_rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    let mut rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION sobc_doc (id TEXT PRIMARY KEY, b INT) \
             WITH (engine='document_strict')",
            "INSERT INTO sobc_doc (id, b) VALUES ('r1', 1)",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_union_branch_evaluates_its_own_entry() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let union_all = "SELECT b + 1 AS a, * FROM sobc_doc \
                     UNION ALL SELECT b + 2 AS a, * FROM sobc_doc";
    let columns = srv
        .query_column_names(union_all)
        .await
        .unwrap_or_else(|e| panic!("{union_all}: {e}"));
    assert_eq!(columns, ["a", "id", "b"]);
    assert_eq!(
        sorted_rows(&srv, union_all).await,
        vec![row(&["2", "r1", "1"]), row(&["3", "r1", "1"])]
    );

    // A distinct union keeps both rows: their computed values differ.
    let union = "SELECT b + 1 AS a, * FROM sobc_doc UNION SELECT b + 2 AS a, * FROM sobc_doc";
    assert_eq!(
        sorted_rows(&srv, union).await,
        vec![row(&["2", "r1", "1"]), row(&["3", "r1", "1"])]
    );

    let intersect = "SELECT b + 1 AS a, * FROM sobc_doc \
                     INTERSECT SELECT b + 2 AS a, * FROM sobc_doc";
    assert!(sorted_rows(&srv, intersect).await.is_empty());

    let except = "SELECT b + 1 AS a, * FROM sobc_doc EXCEPT SELECT b + 2 AS a, * FROM sobc_doc";
    assert_eq!(
        sorted_rows(&srv, except).await,
        vec![row(&["2", "r1", "1"])]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_union_branch_draws_its_own_sequence_values() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(&srv, &["CREATE SEQUENCE sobc_seq START 1 INCREMENT 1"]).await;

    let sql = "SELECT nextval('sobc_seq') AS n, id FROM sobc_doc \
               UNION ALL SELECT nextval('sobc_seq') + 100 AS n, id FROM sobc_doc";
    assert_eq!(
        sorted_rows(&srv, sql).await,
        vec![row(&["1", "r1"]), row(&["102", "r1"])]
    );
}
