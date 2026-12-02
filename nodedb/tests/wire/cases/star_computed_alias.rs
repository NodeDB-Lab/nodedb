// SPDX-License-Identifier: BUSL-1.1

//! Pins a computed entry beside `SELECT *`, and a qualified star over LATERAL.
//!
//! A computed alias that shares a stored column's name returns both values,
//! as PostgreSQL does. `ORDER BY` on a computed alias sorts by the computed
//! value. A qualified star over a LATERAL join returns only its relation.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The wire column names and the rows of `sql`.
async fn answer(srv: &TestServer, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let columns = srv
        .query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    (columns, rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_computed_alias_keeps_the_stored_column_of_its_name() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION sca_strict (b INT, a INT, id TEXT PRIMARY KEY) \
             WITH (engine='document_strict')",
            "INSERT INTO sca_strict (b, a, id) VALUES (2, 1, 'r1')",
            "CREATE COLLECTION sca_col (v BIGINT, id TEXT PRIMARY KEY, w TEXT) \
             WITH (engine='columnar')",
            "INSERT INTO sca_col (v, id, w) VALUES (7, 'k1', 'x')",
        ],
    )
    .await;

    let (columns, rows) = answer(&srv, "SELECT b + 1 AS a, * FROM sca_strict").await;
    assert_eq!(columns, ["a", "b", "a", "id"]);
    assert_eq!(rows, vec![vec!["3", "2", "1", "r1"]]);

    // A key equality reads one row by point lookup, with the same answer.
    let (columns, rows) =
        answer(&srv, "SELECT b + 1 AS a, * FROM sca_strict WHERE id = 'r1'").await;
    assert_eq!(columns, ["a", "b", "a", "id"]);
    assert_eq!(rows, vec![vec!["3", "2", "1", "r1"]]);

    // A columnar scan evaluates the entry on the Data Plane.
    let (columns, rows) = answer(&srv, "SELECT v + 1 AS w, * FROM sca_col").await;
    assert_eq!(columns, ["w", "v", "id", "w"]);
    assert_eq!(rows, vec![vec!["8", "7", "k1", "x"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_a_computed_alias_sorts_by_its_value() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION sca_sorted (k TEXT PRIMARY KEY, n INT) \
             WITH (engine='document_strict')",
            "INSERT INTO sca_sorted (k, n) VALUES ('r1', 1)",
            "INSERT INTO sca_sorted (k, n) VALUES ('r2', 3)",
            "INSERT INTO sca_sorted (k, n) VALUES ('r3', 2)",
        ],
    )
    .await;

    let (columns, rows) = answer(&srv, "SELECT 0 - n AS neg, * FROM sca_sorted ORDER BY neg").await;
    assert_eq!(columns, ["neg", "k", "n"]);
    assert_eq!(
        rows,
        vec![
            vec!["-3", "r2", "3"],
            vec!["-2", "r3", "2"],
            vec!["-1", "r1", "1"],
        ]
    );

    // Without a star the alias sorts the same way.
    let (_, rows) = answer(
        &srv,
        "SELECT 0 - n AS neg FROM sca_sorted ORDER BY neg DESC",
    )
    .await;
    assert_eq!(rows, vec![vec!["-1"], vec!["-2"], vec!["-3"]]);
}

/// `sca_left (id, x)` and `sca_right (k, lid, y)`, one row each.
async fn seed_lateral(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION sca_left (id TEXT PRIMARY KEY, x INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION sca_right (k TEXT PRIMARY KEY, lid TEXT, y INT) \
             WITH (engine='document_strict')",
            "INSERT INTO sca_left (id, x) VALUES ('l1', 10)",
            "INSERT INTO sca_right (k, lid, y) VALUES ('r1', 'l1', 20)",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_qualified_lateral_star_returns_only_its_relation() {
    let srv = TestServer::start().await;
    seed_lateral(&srv).await;

    // A top-k LATERAL correlates on an equality.
    let top_k = "SELECT x.* FROM sca_left l, \
                 LATERAL (SELECT * FROM sca_right r WHERE r.lid = l.id \
                 ORDER BY r.y DESC LIMIT 1) x";
    let (columns, rows) = answer(&srv, top_k).await;
    assert_eq!(columns, ["k", "lid", "y"]);
    assert_eq!(rows, vec![vec!["r1", "l1", "20"]]);

    let outer = "SELECT l.* FROM sca_left l, \
                 LATERAL (SELECT * FROM sca_right r WHERE r.lid = l.id \
                 ORDER BY r.y DESC LIMIT 1) x";
    let (columns, rows) = answer(&srv, outer).await;
    assert_eq!(columns, ["id", "x"]);
    assert_eq!(rows, vec![vec!["l1", "10"]]);

    // A loop LATERAL lists only the columns its inner SELECT names.
    let looped = "SELECT x.*, l.id FROM sca_left l \
                  JOIN LATERAL (SELECT r.k, r.y FROM sca_right r WHERE r.y > l.x) x ON true";
    let (columns, rows) = answer(&srv, looped).await;
    assert_eq!(columns, ["k", "y", "id"]);
    assert_eq!(rows, vec![vec!["r1", "20", "l1"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_narrowed_top_k_lateral_lists_only_its_inner_columns() {
    let srv = TestServer::start().await;
    seed_lateral(&srv).await;

    let from = "FROM sca_left l, \
                LATERAL (SELECT r.k AS rk, r.y FROM sca_right r WHERE r.lid = l.id \
                ORDER BY r.y DESC LIMIT 1) x";
    let (columns, rows) = answer(&srv, &format!("SELECT x.* {from}")).await;
    assert_eq!(columns, ["rk", "y"]);
    assert_eq!(rows, vec![vec!["r1", "20"]]);

    // A renamed inner column reads its source column by its output name.
    let (columns, rows) = answer(&srv, &format!("SELECT x.rk, l.id {from}")).await;
    assert_eq!(columns, ["rk", "id"]);
    assert_eq!(rows, vec![vec!["r1", "l1"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nested_computed_alias_keeps_the_stored_column_of_its_name() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION sca_body (b INT, a INT, id TEXT PRIMARY KEY) \
             WITH (engine='document_strict')",
            "INSERT INTO sca_body (b, a, id) VALUES (2, 1, 'r1')",
            "CREATE COLLECTION sca_branch (v BIGINT, id TEXT PRIMARY KEY, w TEXT) \
             WITH (engine='columnar')",
            "INSERT INTO sca_branch (v, id, w) VALUES (7, 'k1', 'x')",
        ],
    )
    .await;

    // A derived table returns both columns named `a`.
    let derived = "SELECT * FROM (SELECT b + 1 AS a, * FROM sca_body) s";
    let (columns, rows) = answer(&srv, derived).await;
    assert_eq!(columns, ["a", "b", "a", "id"]);
    assert_eq!(rows, vec![vec!["3", "2", "1", "r1"]]);

    // An outer filter reads the body's rows by name.
    let filtered = "SELECT * FROM (SELECT b + 1 AS a, * FROM sca_body) s WHERE s.b = 2";
    let (columns, rows) = answer(&srv, filtered).await;
    assert_eq!(columns, ["a", "b", "a", "id"]);
    assert_eq!(rows, vec![vec!["3", "2", "1", "r1"]]);

    // Each UNION branch evaluates its own entry beside its star.
    let union = "SELECT v + 1 AS w, * FROM sca_branch \
                 UNION ALL SELECT v + 2 AS w, * FROM sca_branch";
    let (columns, mut rows) = answer(&srv, union).await;
    rows.sort();
    assert_eq!(columns, ["w", "v", "id", "w"]);
    assert_eq!(
        rows,
        vec![vec!["8", "7", "k1", "x"], vec!["9", "7", "k1", "x"]]
    );
}
