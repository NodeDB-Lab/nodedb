// SPDX-License-Identifier: BUSL-1.1

//! A `WHERE` or SELECT-list subquery plans as a join. The outer columns keep
//! their values when the outer side is a timeseries scan or an index lookup.

use crate::harness::TestServer;

async fn setup(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION jsq_ts (ts TIMESTAMP TIME_KEY, id VARCHAR, g VARCHAR, n INT) \
         WITH (engine='timeseries')",
        "CREATE COLLECTION jsq_doc (id TEXT PRIMARY KEY, g TEXT, n INT) \
         WITH (engine='document_strict')",
        "CREATE INDEX jsq_doc_g ON jsq_doc (g)",
        "CREATE COLLECTION jsq_r (id TEXT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
        "INSERT INTO jsq_ts (ts, id, g, n) VALUES \
         ('2024-01-01 00:00:00', 'a', 'x', 1), \
         ('2024-01-01 00:01:00', 'b', 'y', 2), \
         ('2024-01-01 00:02:00', 'c', 'x', 3)",
        "INSERT INTO jsq_doc (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2), ('c', 'x', 3)",
        "INSERT INTO jsq_r (id, g) VALUES ('r1', 'x'), ('r2', 'z')",
    ] {
        server.exec(sql).await.expect(sql);
    }
}

async fn assert_rows(server: &TestServer, sql: &str, expected: &[&[&str]]) {
    let mut rows = server.query_rows(sql).await.expect(sql);
    rows.sort();
    assert_eq!(rows, expected, "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subquery_keeps_the_outer_columns() {
    let server = TestServer::start().await;
    setup(&server).await;
    // The document side reads through its index on `g`.
    for (table, only) in [("jsq_ts", ""), ("jsq_doc", "t.g = 'x' AND ")] {
        for predicate in [
            "t.g IN (SELECT g FROM jsq_r)",
            "t.g = ANY (SELECT g FROM jsq_r)",
            "EXISTS (SELECT 1 FROM jsq_r x WHERE x.g = t.g)",
        ] {
            let filter = format!("WHERE {only}{predicate}");
            assert_rows(
                &server,
                &format!("SELECT t.id AS k, t.n + 1 AS v FROM {table} t {filter}"),
                &[&["a", "2"], &["c", "4"]],
            )
            .await;
            // No alias: the collection name qualifies the columns.
            let bare = filter.replace("t.g", &format!("{table}.g"));
            assert_rows(
                &server,
                &format!("SELECT {table}.id AS k, {table}.n + 1 AS v FROM {table} {bare}"),
                &[&["a", "2"], &["c", "4"]],
            )
            .await;
            assert_rows(
                &server,
                &format!("SELECT t.g AS k, count(*) AS c, sum(t.n) AS s FROM {table} t {filter} GROUP BY t.g"),
                &[&["x", "2", "4"]],
            )
            .await;
            assert_rows(
                &server,
                &format!("SELECT t.id, row_number() OVER (ORDER BY t.n DESC) AS w FROM {table} t {filter}"),
                &[&["a", "2"], &["c", "1"]],
            )
            .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_negated_or_scalar_subquery_keeps_the_outer_columns() {
    let server = TestServer::start().await;
    setup(&server).await;
    for predicate in [
        "t.g NOT IN (SELECT g FROM jsq_r)",
        "NOT EXISTS (SELECT 1 FROM jsq_r x WHERE x.g = t.g)",
    ] {
        assert_rows(
            &server,
            &format!("SELECT t.id AS k, t.n + 1 AS v FROM jsq_ts t WHERE {predicate}"),
            &[&["b", "3"]],
        )
        .await;
    }
    assert_rows(
        &server,
        "SELECT t.id AS k, (SELECT max(x.id) FROM jsq_r x WHERE x.g = t.g) AS m FROM jsq_ts t",
        &[&["a", "r1"], &["b", ""], &["c", "r1"]],
    )
    .await;
}
