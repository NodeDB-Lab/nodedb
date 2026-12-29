// SPDX-License-Identifier: BUSL-1.1

//! A subquery value and a renamed sort column keep the rows and their order.

use crate::harness::TestServer;

async fn seeded() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION sq_t (id INT PRIMARY KEY, k INT, n INT) WITH (engine='document_strict')",
        "CREATE INDEX sq_t_k ON sq_t (k)",
        "INSERT INTO sq_t (id, k, n) VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3), (4, 1, NULL), (5, 3, -1)",
        "CREATE COLLECTION sq_u (id INT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "INSERT INTO sq_u (id, n) VALUES (1, 2), (2, 8), (3, 5)",
        "CREATE COLLECTION sq_ts (ts TIMESTAMP TIME_KEY, id VARCHAR, n INT) WITH (engine='timeseries')",
        "INSERT INTO sq_ts (ts, id, n) VALUES ('2024-01-01 00:00:00', 'a', 1), \
         ('2024-01-01 00:01:00', 'b', 5)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
}

/// A table read through its index, and a timeseries, keep their alias beside
/// the joined value of a subquery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aliased_side_beside_a_subquery_value_keeps_its_columns() {
    let server = seeded().await;
    for (sql, expected) in [
        (
            "SELECT t.id, t.n FROM sq_t t WHERE t.k = 1 AND t.n > (SELECT min(n) FROM sq_u) - 1",
            vec![vec!["2", "2"]],
        ),
        (
            "SELECT s.id, s.n FROM sq_ts s WHERE s.n > (SELECT min(n) FROM sq_u) + 1",
            vec![vec!["b", "5"]],
        ),
        (
            "SELECT max(s.n) FROM sq_ts s WHERE s.n > (SELECT min(n) FROM sq_u) + 1",
            vec![vec!["5"]],
        ),
    ] {
        assert_eq!(server.query_rows(sql).await.expect(sql), expected, "{sql}");
    }
}

/// A join sorted by a column that the SELECT list renames to its own name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_sorts_by_a_column_renamed_to_itself() {
    let server = seeded().await;
    let sql = "SELECT u.n AS n FROM sq_t t JOIN sq_u u ON t.id = u.id ORDER BY u.n DESC";
    assert_eq!(
        server.query_text(sql).await.expect(sql),
        ["8", "5", "2"],
        "{sql}"
    );
}

/// A position that names a comparison with a subquery sorts by its value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_sorts_by_a_comparison_with_a_subquery() {
    let server = seeded().await;
    let sql = "SELECT (t.n > (SELECT min(u.n) FROM sq_u u)), t.id FROM sq_t t \
               ORDER BY 1 DESC, 2 DESC";
    assert_eq!(
        server.query_rows(sql).await.expect(sql),
        [["", "4"], ["t", "3"], ["f", "5"], ["f", "2"], ["f", "1"]],
        "{sql}"
    );
}
