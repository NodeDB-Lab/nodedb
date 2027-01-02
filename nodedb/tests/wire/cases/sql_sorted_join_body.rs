// SPDX-License-Identifier: BUSL-1.1

//! A subquery that joins and then sorts or limits gives each column to the
//! query above it.

use crate::harness::TestServer;

async fn seeded() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION body_strict (id TEXT PRIMARY KEY, g TEXT, n INT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION body_open",
        "CREATE COLLECTION body_name (id TEXT PRIMARY KEY, g TEXT, name TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION body_outer (id TEXT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
        "INSERT INTO body_strict (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2)",
        "INSERT INTO body_open (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2)",
        "INSERT INTO body_name (id, g, name) VALUES ('1', 'x', 'Ex'), ('3', 'z', 'Zed')",
        "INSERT INTO body_outer (id, g) VALUES ('1', 'x'), ('2', 'k')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
}

async fn check(server: &TestServer, sql: &str, expected: &[&[&str]]) {
    let rows = server.query_rows(sql).await.expect(sql);
    assert_eq!(rows, expected, "{sql}");
}

#[tokio::test]
async fn a_sorted_or_limited_join_body_keeps_its_values() {
    let server = seeded().await;
    for table in ["body_strict", "body_open"] {
        let body = format!(
            "SELECT t.id, r.name, t.n FROM {table} t LEFT JOIN body_name r ON r.g = t.g ORDER BY 1"
        );
        let all: &[&[&str]] = &[&["a", "Ex", "1"], &["b", "", "2"]];
        check(&server, &format!("SELECT * FROM ({body}) q"), all).await;
        check(&server, &format!("SELECT * FROM ({body} LIMIT 5) q"), all).await;
        check(
            &server,
            &format!("WITH q AS ({body} LIMIT 2 OFFSET 1) SELECT * FROM q"),
            &[&["b", "", "2"]],
        )
        .await;
        check(
            &server,
            &format!("SELECT q.id FROM ({body}) q WHERE q.name = 'Ex'"),
            &[&["a"]],
        )
        .await;
        check(
            &server,
            &format!(
                "SELECT * FROM (SELECT t.id, t.n + 1 AS m, r.name FROM {table} t \
                 JOIN body_name r ON r.g = t.g ORDER BY 1 LIMIT 1) q"
            ),
            &[&["a", "2", "Ex"]],
        )
        .await;
    }
}

#[tokio::test]
async fn a_sorted_join_body_keeps_its_values_under_a_group_a_join_and_a_union() {
    let server = seeded().await;
    for table in ["body_strict", "body_open"] {
        let body = format!(
            "SELECT t.id, t.g, r.name, t.n FROM {table} t JOIN body_name r ON r.g = t.g \
             ORDER BY t.id LIMIT 5"
        );
        check(
            &server,
            &format!("SELECT q.name, count(*) AS c, sum(q.n) AS s FROM ({body}) q GROUP BY q.name"),
            &[&["Ex", "1", "1"]],
        )
        .await;
        check(
            &server,
            &format!(
                "SELECT o.id, q.n, q.name FROM body_outer o LEFT JOIN ({body}) q ON q.g = o.g \
                 ORDER BY o.id"
            ),
            &[&["1", "1", "Ex"], &["2", "", ""]],
        )
        .await;
        check(
            &server,
            &format!(
                "SELECT * FROM (SELECT t.id, r.name FROM {table} t JOIN body_name r ON r.g = t.g \
                 ORDER BY 1) q UNION ALL SELECT '0', 'u' ORDER BY 1"
            ),
            &[&["0", "u"], &["a", "Ex"]],
        )
        .await;
    }
}
