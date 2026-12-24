// SPDX-License-Identifier: BUSL-1.1

//! The recursive arm of `WITH RECURSIVE` follows the join the statement names.
//!
//! `{t}` holds the chain a, b, c under 'root', and z under 'none'. A walk
//! that loses its link returns z, or every row once per step. A join the
//! recursion cannot follow is refused with 0A000.

use crate::harness::TestServer;

async fn run(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn seeded(engine: &str) -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        &format!(
            "CREATE COLLECTION t (id TEXT PRIMARY KEY, parent TEXT, v INT) \
             WITH (engine='{engine}')"
        ),
        "INSERT INTO t (id, parent, v) VALUES ('a', 'root', 1)",
        "INSERT INTO t (id, parent, v) VALUES ('b', 'a', 2)",
        "INSERT INTO t (id, parent, v) VALUES ('c', 'b', 3)",
        "INSERT INTO t (id, parent, v) VALUES ('z', 'none', 9)",
        "CREATE COLLECTION o (id TEXT PRIMARY KEY, parent TEXT) WITH (engine='document_strict')",
        "INSERT INTO o (id, parent) VALUES ('q', 'a')",
    ] {
        run(&server, sql).await;
    }
    server
}

/// The walk from the row under 'root', with `from` as the recursive arm's
/// FROM clause and everything after it.
fn walk(from: &str) -> String {
    format!(
        "WITH RECURSIVE r AS (SELECT id, parent, v FROM t WHERE parent = 'root' \
         UNION ALL SELECT c.id, c.parent, c.v FROM {from}) SELECT id FROM r"
    )
}

async fn check_links(engine: &str) {
    let server = seeded(engine).await;
    for (from, want) in [
        // Each spelling of the link. Mutation: return `None` from
        // `column_link` for a parenthesized or reversed equality.
        ("t c JOIN r ON c.parent = r.id", &["a", "b", "c"][..]),
        ("t c JOIN r ON r.id = c.parent", &["a", "b", "c"]),
        ("t c JOIN r ON (c.parent = r.id)", &["a", "b", "c"]),
        ("r JOIN t c ON c.parent = r.id", &["a", "b", "c"]),
        ("t c, r WHERE c.parent = r.id", &["a", "b", "c"]),
        ("t c CROSS JOIN r WHERE c.parent = r.id", &["a", "b", "c"]),
        // A second conjunct filters. Mutation: drop the conjuncts after the
        // link, which returns a, b, c in each case.
        ("t c JOIN r ON c.parent = r.id AND c.v < 3", &["a", "b"]),
        ("t c JOIN r ON c.parent = r.id WHERE c.v < 3", &["a", "b"]),
        ("t c JOIN r ON c.parent = r.id AND r.parent = 'zzz'", &["a"]),
        (
            "t c JOIN r ON c.parent = r.id WHERE r.parent = 'root'",
            &["a", "b"],
        ),
        (
            "t c JOIN r ON c.parent = r.id AND c.v = r.v + 1",
            &["a", "b", "c"],
        ),
        ("t c JOIN r ON c.parent = r.id AND c.v = r.v", &["a"]),
    ] {
        let sql = walk(from);
        let mut ids = server
            .query_text(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        ids.sort();
        assert_eq!(ids, want, "{engine}: {sql}");
    }

    // Mutation: plan a missing link as `None`. The walk then returns z.
    for from in [
        "t c JOIN r ON c.parent > r.id",
        "t c JOIN r ON c.parent = r.id OR c.v = 9",
        "t c JOIN r ON true",
        "t c JOIN r ON lower(c.parent) = r.id",
        "t c JOIN r ON c.parent = 'a'",
        "t c CROSS JOIN r",
        "t c NATURAL JOIN r",
        "t c RIGHT JOIN r ON c.parent = r.id",
        "t c JOIN r ON c.parent = r.id JOIN o ON o.id = c.id",
        "o c JOIN r ON c.parent = r.id",
    ] {
        // `o` has no column `v`, so its arm lists the columns it has.
        let sql = walk(from).replace("c.v FROM o", "1 FROM o");
        server.expect_error(&sql, "SQLSTATE 0A000").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_recursion_follows_its_join() {
    check_links("document_strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_recursion_follows_its_join() {
    check_links("document_schemaless").await;
}

/// `USING` links the column both relations carry. Two rows share one `g`, so
/// UNION closes over the group and leaves the other group out.
/// Mutation: refuse or drop `JoinConstraint::Using`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn using_links_the_shared_column() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION u (id TEXT PRIMARY KEY, g INT) WITH (engine='document_strict')",
        "INSERT INTO u (id, g) VALUES ('a', 1)",
        "INSERT INTO u (id, g) VALUES ('b', 1)",
        "INSERT INTO u (id, g) VALUES ('c', 2)",
    ] {
        run(&server, sql).await;
    }
    let sql = "WITH RECURSIVE r AS (SELECT id, g FROM u WHERE id = 'a' \
               UNION SELECT c.id, c.g FROM u c JOIN r USING (g)) SELECT id FROM r ORDER BY id";
    assert_eq!(server.query_text(sql).await.expect(sql), ["a", "b"]);
}
