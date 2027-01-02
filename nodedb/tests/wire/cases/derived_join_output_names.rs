// SPDX-License-Identifier: BUSL-1.1

//! The outer query reads a join body by its output names: a star of one join
//! side, and a join that is a branch of a set operation.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

async fn people_and_books(server: &TestServer, engine: &str) -> (String, String) {
    let (people, books) = (format!("djp_{engine}"), format!("djb_{engine}"));
    for sql in [
        format!(
            "CREATE COLLECTION {people} (id INT PRIMARY KEY, name TEXT) WITH (engine='{engine}')"
        ),
        format!(
            "CREATE COLLECTION {books} (id INT PRIMARY KEY, tid INT, name TEXT, n INT) \
             WITH (engine='{engine}')"
        ),
        format!("INSERT INTO {people} (id, name) VALUES (1, 'ali'), (2, 'siti')"),
        format!(
            "INSERT INTO {books} (id, tid, name, n) VALUES (7, 1, 'buku', 10), (8, 1, 'pen', 50)"
        ),
    ] {
        server.exec(&sql).await.expect(&sql);
    }
    (people, books)
}

async fn check(server: &TestServer, engine: &str, cases: Vec<(String, Vec<Vec<&str>>)>) {
    for (sql, expected) in cases {
        assert_eq!(
            server.query_rows(&sql).await.expect(&sql),
            expected,
            "{engine}: {sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_side_star_is_read_by_the_columns_of_that_side() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (p, b) = people_and_books(&server, engine).await;
        let inner = format!("(SELECT y.* FROM {p} x JOIN {b} y ON x.id = y.tid) q");
        let left = format!("(SELECT y.* FROM {p} x LEFT JOIN {b} y ON x.id = y.tid) q");
        check(
            &server,
            engine,
            vec![
                (
                    format!("SELECT q.name FROM {left} ORDER BY q.name"),
                    vec![vec!["buku"], vec!["pen"], vec![""]],
                ),
                (
                    format!("SELECT DISTINCT q.name FROM {left} ORDER BY q.name"),
                    vec![vec!["buku"], vec!["pen"], vec![""]],
                ),
                (format!("SELECT sum(q.n) FROM {inner}"), vec![vec!["60"]]),
                (
                    format!("SELECT q.name FROM {inner} WHERE q.id = 7"),
                    vec![vec!["buku"]],
                ),
                (
                    format!("SELECT q.id, q.tid, q.name, q.n FROM {inner} WHERE q.id = 8"),
                    vec![vec!["8", "1", "pen", "50"]],
                ),
                (
                    format!("SELECT count(*) FROM (SELECT * FROM {inner}) z"),
                    vec![vec!["2"]],
                ),
                (
                    format!(
                        "SELECT q.name, q.m FROM (SELECT y.*, x.name AS m FROM {p} x \
                         JOIN {b} y ON x.id = y.tid) q ORDER BY q.id"
                    ),
                    vec![vec!["buku", "ali"], vec!["pen", "ali"]],
                ),
                (
                    format!(
                        "WITH q AS (SELECT y.* FROM {p} x JOIN {b} y ON x.id = y.tid) \
                         SELECT name, count(*) FROM q GROUP BY name ORDER BY name"
                    ),
                    vec![vec!["buku", "1"], vec!["pen", "1"]],
                ),
                (
                    format!("SELECT z.name FROM {p} z JOIN {inner} ON z.id = q.tid WHERE q.n > 20"),
                    vec![vec!["ali"]],
                ),
            ],
        )
        .await;
    }
}

/// A closed side lists its declared columns and no stored key beside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_over_a_side_star_lists_the_declared_columns() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "columnar", "kv"] {
        let (p, b) = people_and_books(&server, engine).await;
        let sql = format!(
            "SELECT * FROM (SELECT y.* FROM {p} x JOIN {b} y ON x.id = y.tid) q ORDER BY q.id"
        );
        check(
            &server,
            engine,
            vec![(
                sql,
                vec![vec!["7", "1", "buku", "10"], vec!["8", "1", "pen", "50"]],
            )],
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_branch_of_a_set_operation_is_read_by_its_output_names() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (p, b) = people_and_books(&server, engine).await;
        let books = format!("SELECT y.name FROM {p} x JOIN {b} y ON x.id = y.tid");
        let people = format!("SELECT name FROM {p}");
        check(
            &server,
            engine,
            vec![
                (
                    format!("SELECT count(name) FROM ({books} UNION ALL {people}) q"),
                    vec![vec!["4"]],
                ),
                (
                    format!(
                        "SELECT upper(name) FROM ({people} UNION ALL {books}) q \
                         WHERE name > 'b' ORDER BY 1"
                    ),
                    vec![vec!["BUKU"], vec!["PEN"], vec!["SITI"]],
                ),
                (
                    format!("SELECT max(name) FROM ({books} EXCEPT {people}) q"),
                    vec![vec!["pen"]],
                ),
                (
                    format!(
                        "SELECT max(name) FROM (SELECT x.name FROM {p} x JOIN {b} y \
                         ON x.id = y.tid INTERSECT {people}) q"
                    ),
                    vec![vec!["ali"]],
                ),
                // Two output columns of one name stay apart by position.
                (
                    format!(
                        "SELECT x.name, y.name FROM {p} x JOIN {b} y ON x.id = y.tid \
                         UNION SELECT name, name FROM {p} WHERE id = 2 ORDER BY 2"
                    ),
                    vec![
                        vec!["ali", "buku"],
                        vec!["ali", "pen"],
                        vec!["siti", "siti"],
                    ],
                ),
            ],
        )
        .await;
    }
}

/// `WITH q(a, b) AS (...)` renames by position, whatever the body calls its
/// columns: a plain column, an unaliased expression, or an aggregate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_alias_list_names_the_values_of_the_body() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (p, b) = people_and_books(&server, engine).await;
        check(
            &server,
            engine,
            vec![
                (
                    format!("WITH q(a) AS (SELECT x.n + 1 FROM {b} x) SELECT a FROM q ORDER BY 1"),
                    vec![vec!["11"], vec!["51"]],
                ),
                (
                    format!("WITH q(a) AS (SELECT (x.n) FROM {b} x) SELECT a FROM q ORDER BY 1"),
                    vec![vec!["10"], vec!["50"]],
                ),
                (
                    format!(
                        "WITH q(a, b) AS (SELECT name, upper(name) FROM {b}) \
                         SELECT a, b FROM q ORDER BY 1"
                    ),
                    vec![vec!["buku", "BUKU"], vec!["pen", "PEN"]],
                ),
                (
                    format!(
                        "WITH q(a, b) AS (SELECT tid, sum(n) + 1 FROM {b} GROUP BY tid) \
                         SELECT a, b FROM q"
                    ),
                    vec![vec!["1", "61"]],
                ),
                (
                    format!("SELECT c0 FROM (SELECT x.n * 2 FROM {b} x) q(c0) ORDER BY 1"),
                    vec![vec!["20"], vec!["100"]],
                ),
                (
                    format!(
                        "WITH q(a) AS (SELECT x.n * 2 FROM {b} x ORDER BY x.n DESC LIMIT 1) \
                         SELECT a FROM q"
                    ),
                    vec![vec!["100"]],
                ),
                // Nested derived tables with column alias lists over unnamed expressions.
                (
                    format!(
                        "SELECT u, v FROM (SELECT z.u + 10, z.v + 20 \
                         FROM (SELECT x.n + 1, x.id FROM {b} x) AS z(u, v)) AS q(u, v) \
                         ORDER BY v"
                    ),
                    vec![vec!["21", "27"], vec!["61", "28"]],
                ),
                // Duplicate body column names renamed to distinct aliases.
                (
                    format!(
                        "WITH q(u, v) AS (SELECT x.n, x.n FROM {b} x) \
                         SELECT u, v FROM q ORDER BY u"
                    ),
                    vec![vec!["10", "10"], vec!["50", "50"]],
                ),
                (
                    format!(
                        "WITH q(u, v) AS (SELECT x.n, x.n FROM {b} x WHERE x.id = 7) \
                         SELECT u, v FROM q"
                    ),
                    vec![vec!["10", "10"]],
                ),
                (
                    format!(
                        "WITH q(u, v) AS (SELECT x.id AS c, x.n AS c FROM {b} x) \
                         SELECT u, v FROM q ORDER BY u"
                    ),
                    vec![vec!["7", "10"], vec!["8", "50"]],
                ),
                (
                    format!(
                        "WITH q(u, v) AS (SELECT x.name, y.name FROM {p} x JOIN {b} y \
                         ON x.id = y.tid ORDER BY y.n DESC) \
                         SELECT u, v FROM q"
                    ),
                    vec![vec!["ali", "pen"], vec!["ali", "buku"]],
                ),
                (
                    format!(
                        "WITH q(u, v) AS (SELECT x.name, y.name FROM {p} x JOIN {b} y \
                         ON x.id = y.tid ORDER BY y.name ASC) \
                         SELECT u, v FROM q"
                    ),
                    vec![vec!["ali", "buku"], vec!["ali", "pen"]],
                ),
            ],
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expression_beside_a_side_star_keeps_its_value() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (p, b) = people_and_books(&server, engine).await;
        let body =
            format!("SELECT y.*, upper(x.name) AS owner FROM {p} x JOIN {b} y ON x.id = y.tid");
        // The column order of a `*` differs by engine, so each row is read
        // for the value the expression gives.
        for sql in [
            format!("SELECT * FROM ({body}) q"),
            format!("WITH q AS ({body}) SELECT * FROM q"),
        ] {
            let rows = server.query_rows(&sql).await.expect(&sql);
            assert_eq!(rows.len(), 2, "{engine}: {sql}");
            for row in rows {
                assert_eq!(
                    row.last().map(String::as_str),
                    Some("ALI"),
                    "{engine}: {sql}"
                );
            }
        }
    }
}
