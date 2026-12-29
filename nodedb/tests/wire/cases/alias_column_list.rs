// SPDX-License-Identifier: BUSL-1.1

//! `WITH q(x, y) AS (...)` and `FROM (...) AS q(x, y)` rename the body's
//! columns by position.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_column_list_renames_the_body_by_position() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION acl (id TEXT PRIMARY KEY, g TEXT, n INT) WITH (engine='document_strict')",
        "INSERT INTO acl (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2), ('c', 'x', 3)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for (sql, expected) in [
        (
            "SELECT q.x FROM (SELECT id FROM acl WHERE n = 1) q(x)",
            vec!["a"],
        ),
        (
            "SELECT x || y FROM (SELECT id, n FROM acl) q(x, y) ORDER BY y DESC",
            vec!["c3", "b2", "a1"],
        ),
        (
            "WITH q(x) AS (SELECT id FROM acl) SELECT x FROM q ORDER BY x",
            vec!["a", "b", "c"],
        ),
        (
            "WITH q(x) AS (SELECT id FROM acl) SELECT * FROM q ORDER BY x",
            vec!["a", "b", "c"],
        ),
        (
            "WITH q(x, y) AS (SELECT g, count(*) FROM acl GROUP BY g) SELECT x || y FROM q ORDER BY x",
            vec!["x2", "y1"],
        ),
        (
            "WITH q(x) AS (SELECT id FROM acl) SELECT q.x || acl.n FROM q JOIN acl ON acl.id = q.x ORDER BY 1",
            vec!["a1", "b2", "c3"],
        ),
        (
            "SELECT q.x || acl.n FROM acl JOIN (SELECT id FROM acl) q(x) ON acl.id = q.x ORDER BY 1",
            vec!["a1", "b2", "c3"],
        ),
        (
            "WITH q(x) AS (SELECT n FROM acl) SELECT sum(x) FROM q WHERE x > 1",
            vec!["5"],
        ),
        (
            "WITH q(x) AS (SELECT id FROM acl UNION ALL SELECT g FROM acl) SELECT count(x) FROM q",
            vec!["6"],
        ),
        ("WITH q(x) AS (SELECT 5) SELECT x + 1 FROM q", vec!["6"]),
        // Two columns of one name, told apart by the list.
        (
            "SELECT x || y FROM (SELECT p.id, q.id FROM acl p CROSS JOIN acl q WHERE q.n = 2) d(x, y) ORDER BY x",
            vec!["ab", "bb", "cb"],
        ),
        (
            "WITH d(x, y) AS (SELECT p.id, q.n FROM acl p JOIN acl q ON p.id = q.id ORDER BY q.n DESC LIMIT 2) SELECT x || y FROM d ORDER BY x",
            vec!["b2", "c3"],
        ),
        // The new name is a column of the table too. It reads the body's.
        (
            "WITH q(id) AS (SELECT g FROM acl) SELECT id FROM q ORDER BY id",
            vec!["x", "x", "y"],
        ),
        (
            "WITH q(n, id) AS (SELECT id, n FROM acl) SELECT n || id FROM q ORDER BY id",
            vec!["a1", "b2", "c3"],
        ),
        // A short list renames the first columns only.
        (
            "WITH q(x) AS (SELECT id, n FROM acl) SELECT x || n FROM q ORDER BY x",
            vec!["a1", "b2", "c3"],
        ),
    ] {
        assert_eq!(server.query_text(sql).await.expect(sql), expected, "{sql}");
    }
    server
        .expect_error(
            "WITH q(x, y) AS (SELECT id FROM acl) SELECT x FROM q",
            "has 1 columns available but 2 columns specified",
        )
        .await;
}
