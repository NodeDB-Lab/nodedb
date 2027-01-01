// SPDX-License-Identifier: BUSL-1.1

//! Two subqueries over a table read through an index or a time range join in a
//! chain. Each step keeps the columns of the steps before it.

use crate::harness::TestServer;

async fn seeded() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION chain_low (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "INSERT INTO chain_low (id, n) VALUES ('1', 2), ('2', 5)",
        "CREATE COLLECTION chain_strict (id TEXT PRIMARY KEY, g TEXT, n INT) \
         WITH (engine='document_strict')",
        "CREATE INDEX chain_strict_g ON chain_strict (g)",
        "CREATE COLLECTION chain_open",
        "CREATE INDEX chain_open_g ON chain_open (g)",
        "CREATE COLLECTION chain_time (ts TIMESTAMP TIME_KEY, id VARCHAR, g VARCHAR, n INT) \
         WITH (engine='timeseries')",
        "INSERT INTO chain_strict (id, g, n) VALUES \
         ('a', 'x', 1), ('b', 'x', 2), ('c', 'x', 3), ('d', 'y', 3)",
        "INSERT INTO chain_open (id, g, n) VALUES \
         ('a', 'x', 1), ('b', 'x', 2), ('c', 'x', 3), ('d', 'y', 3)",
        "INSERT INTO chain_time (ts, id, g, n) VALUES \
         ('2024-01-01 00:00:00', 'a', 'x', 1), ('2024-01-01 00:01:00', 'b', 'x', 2), \
         ('2024-01-01 00:02:00', 'c', 'x', 3), ('2024-01-01 00:03:00', 'd', 'y', 3)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
}

const TABLES: [(&str, &str); 3] = [
    ("chain_strict", "t.g = 'x'"),
    ("chain_open", "t.g = 'x'"),
    ("chain_time", "t.ts < '2024-01-01 00:03:00'"),
];

#[tokio::test]
async fn two_subqueries_in_where_keep_the_matching_rows() {
    let server = seeded().await;
    for (table, predicate) in TABLES {
        for bounds in [
            "t.n BETWEEN (SELECT min(n) FROM chain_low) AND (SELECT max(n) FROM chain_low)",
            "t.n >= (SELECT min(n) FROM chain_low) AND t.n < (SELECT max(n) FROM chain_low)",
            "EXISTS (SELECT 1 FROM chain_low) AND t.n >= (SELECT min(n) FROM chain_low) \
             AND t.n < (SELECT max(n) FROM chain_low)",
        ] {
            let sql =
                format!("SELECT t.id FROM {table} t WHERE {predicate} AND {bounds} ORDER BY t.id");
            let rows = server.query_rows(&sql).await.expect(&sql);
            assert_eq!(rows, vec![vec!["b"], vec!["c"]], "{sql}");
        }
    }
}

#[tokio::test]
async fn two_subqueries_in_the_select_list_keep_both_values() {
    let server = seeded().await;
    for (table, predicate) in TABLES {
        let sql = format!(
            "SELECT t.id, (SELECT max(n) FROM chain_low) AS high, \
             (SELECT min(n) FROM chain_low) AS low FROM {table} t WHERE {predicate} ORDER BY t.id"
        );
        let rows = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(
            rows,
            vec![
                vec!["a", "5", "2"],
                vec!["b", "5", "2"],
                vec!["c", "5", "2"]
            ],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn delete_with_two_subqueries_removes_the_matching_rows() {
    let server = seeded().await;
    for table in ["chain_strict", "chain_open"] {
        server
            .exec(&format!(
                "DELETE FROM {table} WHERE g = 'x' AND n >= (SELECT min(n) FROM chain_low) \
                 AND n < (SELECT max(n) FROM chain_low)"
            ))
            .await
            .expect(table);
        let rows = server
            .query_rows(&format!("SELECT id FROM {table} ORDER BY id"))
            .await
            .expect(table);
        assert_eq!(rows, vec![vec!["a"], vec!["d"]], "{table}");
    }
}
