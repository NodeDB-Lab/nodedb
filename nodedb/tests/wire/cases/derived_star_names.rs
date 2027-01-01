// SPDX-License-Identifier: BUSL-1.1

//! A query over a derived table or a CTE reads each column of the body by its
//! output name.
//!
//! A body with a star keeps other row keys: a join holds `t.id`, a renamed
//! column its source, and a computed entry an internal key. The outer query
//! reads the output names in its star, its expressions and its filter.

use crate::harness::TestServer;

const ENGINES: [&str; 3] = ["document_strict", "columnar", "kv"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outer_query_reads_a_starred_body_by_its_output_names() {
    let server = TestServer::start().await;
    for (at, engine) in ENGINES.iter().enumerate() {
        let (t, r) = (format!("dsn_t{at}"), format!("dsn_r{at}"));
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, g TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, g, n) VALUES (1, 'x', 3), (2, 'y', 7)"),
            format!(
                "CREATE COLLECTION {r} (rid INT PRIMARY KEY, rg TEXT, name TEXT) \
                 WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {r} (rid, rg, name) VALUES (10, 'x', 'Ex'), (20, 'y', 'Wy')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let lateral = format!("{t} t, LATERAL (SELECT r.name FROM {r} r WHERE r.rg = t.g) l");
        for (sql, expected) in [
            (
                format!("SELECT q.*, 1 AS k FROM (SELECT *, n + 1 AS m FROM {t}) q ORDER BY id"),
                vec![vec!["1", "x", "3", "4", "1"], vec!["2", "y", "7", "8", "1"]],
            ),
            (
                format!("SELECT q.*, q.m + 1 AS k FROM (SELECT *, n AS m FROM {t}) q ORDER BY id"),
                vec![vec!["1", "x", "3", "3", "4"], vec!["2", "y", "7", "7", "8"]],
            ),
            (
                format!(
                    "SELECT q.id, q.m FROM (SELECT *, n + 1 AS m FROM {t}) q ORDER BY q.m DESC"
                ),
                vec![vec!["2", "8"], vec!["1", "4"]],
            ),
            (
                format!(
                    "SELECT q.*, q.m * 2 AS k FROM (SELECT *, n + 1 AS m FROM {t}) q WHERE q.m > 5"
                ),
                vec![vec!["2", "y", "7", "8", "16"]],
            ),
            (
                format!("SELECT q.m, q.id FROM (SELECT *, n AS m FROM {t}) q WHERE q.m > 5"),
                vec![vec!["7", "2"]],
            ),
            (
                format!("SELECT q.id FROM (SELECT *, n AS m FROM {t}) q ORDER BY q.m DESC"),
                vec![vec!["2"], vec!["1"]],
            ),
            // The star covers one column, so the body lists as many entries
            // as it returns columns.
            (
                format!(
                    "SELECT q.*, 1 AS k FROM (SELECT l.*, t.n AS w FROM {lateral}) q ORDER BY w"
                ),
                vec![vec!["Ex", "3", "1"], vec!["Wy", "7", "1"]],
            ),
            (
                format!(
                    "SELECT q.a, q.b FROM (SELECT l.*, t.n + 1 AS w FROM {lateral}) AS q(a, b) ORDER BY b"
                ),
                vec![vec!["Ex", "4"], vec!["Wy", "8"]],
            ),
            (
                format!(
                    "SELECT q.*, 1 AS k FROM (SELECT l.*, t.n AS w FROM {t} t \
                     JOIN (SELECT rg FROM {r}) l ON l.rg = t.g) q ORDER BY w"
                ),
                vec![vec!["x", "3", "1"], vec!["y", "7", "1"]],
            ),
            (
                format!("SELECT l.*, t.n + 1 AS w FROM {lateral} ORDER BY w"),
                vec![vec!["Ex", "4"], vec!["Wy", "8"]],
            ),
            (
                format!(
                    "SELECT q.*, 1 AS k FROM (SELECT l.*, t.n + 1 AS w FROM {lateral}) q ORDER BY w"
                ),
                vec![vec!["Ex", "4", "1"], vec!["Wy", "8", "1"]],
            ),
            (
                format!(
                    "SELECT q.*, 1 AS k FROM (SELECT t.*, t.n + 1 AS w FROM {lateral} WHERE l.name <> 'Ex') q"
                ),
                vec![vec!["2", "y", "7", "8", "1"]],
            ),
            // An entry with no alias is keyed by its text over the relation.
            (
                format!(
                    "SELECT p.*, p.z + 1 AS y FROM (SELECT q.*, 1 AS z \
                     FROM (SELECT t.g, max(t.n), '' FROM {t} t GROUP BY t.g, '') q) p ORDER BY g"
                ),
                vec![vec!["x", "3", "", "1", "2"], vec!["y", "7", "", "1", "2"]],
            ),
            (
                format!(
                    "SELECT q.b, q.a FROM (SELECT max(t.n), t.g FROM {t} t GROUP BY t.g) AS q(a, b) ORDER BY b"
                ),
                vec![vec!["x", "3"], vec!["y", "7"]],
            ),
            (
                format!(
                    "SELECT p.*, 1 AS y FROM (SELECT q.*, 1 AS z \
                     FROM (SELECT upper(t.g), t.id FROM {t} t) q) p ORDER BY id"
                ),
                vec![vec!["X", "1", "1", "1"], vec!["Y", "2", "1", "1"]],
            ),
            // A LATERAL subquery that reads no outer row keeps its own join.
            (
                format!(
                    "SELECT o.rid, q.* FROM {r} o, LATERAL \
                     (SELECT t.*, r.name AS m FROM {t} t JOIN {r} r ON r.rg = t.g) q ORDER BY rid, id"
                ),
                vec![
                    vec!["10", "1", "x", "3", "Ex"],
                    vec!["10", "2", "y", "7", "Wy"],
                    vec!["20", "1", "x", "3", "Ex"],
                    vec!["20", "2", "y", "7", "Wy"],
                ],
            ),
            (
                format!(
                    "SELECT count(*) FROM {r} o WHERE EXISTS (WITH q(a, b) AS \
                     (SELECT t.g, t.n + 1 FROM {t} t) SELECT 1 FROM q WHERE q.b > 7)"
                ),
                vec![vec!["2"]],
            ),
            // A subquery in WHERE joins around the one table of the query.
            (
                format!(
                    "SELECT t.*, t.n AS m, t.g FROM {t} t WHERE t.g IN (SELECT rg FROM {r}) ORDER BY m DESC"
                ),
                vec![vec!["2", "y", "7", "7", "y"], vec!["1", "x", "3", "3", "x"]],
            ),
            (
                format!(
                    "SELECT n AS m, * FROM {t} WHERE n > (SELECT count(*) FROM {r}) ORDER BY id"
                ),
                vec![vec!["3", "1", "x", "3"], vec!["7", "2", "y", "7"]],
            ),
            (
                format!(
                    "SELECT q.*, q.m + 1 AS k FROM (SELECT t.*, t.n AS m FROM {t} t \
                     WHERE EXISTS (SELECT 1 FROM {r} r WHERE r.rg = t.g AND r.name = 'Wy')) q"
                ),
                vec![vec!["2", "y", "7", "7", "8"]],
            ),
            // The body of the outer table is itself a table with a star.
            (
                format!(
                    "SELECT p.*, p.z + 1 AS y FROM (SELECT q.*, q.m + 1 AS z \
                     FROM (SELECT *, n + 1 AS m FROM {t}) q) p ORDER BY id"
                ),
                vec![
                    vec!["1", "x", "3", "4", "5", "6"],
                    vec!["2", "y", "7", "8", "9", "10"],
                ],
            ),
            (
                format!(
                    "SELECT p.z, p.m, p.id FROM (SELECT q.*, q.w AS z \
                     FROM (SELECT *, n AS w, n + 1 AS m FROM {t}) q) p WHERE p.z > 5"
                ),
                vec![vec!["7", "8", "2"]],
            ),
            (
                format!(
                    "SELECT p.*, 1 AS k FROM (SELECT q.*, q.n + 1 AS z \
                     FROM (SELECT * FROM {lateral}) q) p ORDER BY id"
                ),
                vec![
                    vec!["1", "x", "3", "Ex", "4", "1"],
                    vec!["2", "y", "7", "Wy", "8", "1"],
                ],
            ),
            (
                format!("SELECT q.*, 1 AS k FROM (SELECT * FROM {lateral}) q ORDER BY id"),
                vec![
                    vec!["1", "x", "3", "Ex", "1"],
                    vec!["2", "y", "7", "Wy", "1"],
                ],
            ),
            (
                format!(
                    "WITH q AS (SELECT * FROM {lateral}) \
                     SELECT q.*, q.n + 1 AS k FROM q ORDER BY id"
                ),
                vec![
                    vec!["1", "x", "3", "Ex", "4"],
                    vec!["2", "y", "7", "Wy", "8"],
                ],
            ),
            (
                format!(
                    "SELECT q.*, q.n + 1 AS k \
                     FROM (SELECT * FROM {t} t JOIN {r} r ON t.g = r.rg) q ORDER BY id"
                ),
                vec![
                    vec!["1", "x", "3", "10", "x", "Ex", "4"],
                    vec!["2", "y", "7", "20", "y", "Wy", "8"],
                ],
            ),
        ] {
            let rows = server.query_rows(&sql).await.expect(&sql);
            assert_eq!(rows, expected, "{engine}: {sql}");
        }
    }
}

/// A star over an open schema stays a star, and each entry beside it is read
/// by its output name all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outer_query_reads_the_entries_beside_an_open_star() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION dso_t",
        "INSERT INTO dso_t (id, g, n) VALUES ('1', 'x', 3), ('2', 'y', 7)",
        "CREATE COLLECTION dso_r",
        "INSERT INTO dso_r (id, rg, name) VALUES ('10', 'x', 'Ex'), ('20', 'y', 'Wy')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for (sql, expected) in [
        (
            "SELECT q.m, q.id FROM (SELECT *, n AS m FROM dso_t) q WHERE q.m > 5",
            vec![vec!["7", "2"]],
        ),
        (
            "SELECT p.z, p.m, p.g FROM (SELECT q.*, q.m AS z FROM (SELECT *, n AS m FROM dso_t) q) p \
             ORDER BY p.z",
            vec![vec!["3", "3", "x"], vec!["7", "7", "y"]],
        ),
        (
            "SELECT q.w, q.g FROM (SELECT t.*, l.name AS w FROM dso_t t, LATERAL \
             (SELECT r.name FROM dso_r r WHERE r.rg = t.g ORDER BY r.id LIMIT 1) l) q ORDER BY q.w",
            vec![vec!["Ex", "x"], vec!["Wy", "y"]],
        ),
        (
            "WITH q AS (SELECT t.*, t.n AS m FROM dso_t t WHERE t.g IN (SELECT rg FROM dso_r)) \
             SELECT a.m, b.g FROM q a JOIN q b ON a.id = b.id ORDER BY 1",
            vec![vec!["3", "x"], vec!["7", "y"]],
        ),
    ] {
        let rows = server.query_rows(sql).await.expect(sql);
        assert_eq!(rows, expected, "{sql}");
    }
}

/// The collections declare no column. Each field of each document reaches the
/// result, by its bare name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn undeclared_fields_reach_the_outer_query() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION dsu_t",
        "INSERT INTO dsu_t (id, g, n) VALUES ('1', 'x', 3), ('2', 'y', 7)",
        "CREATE COLLECTION dsu_r",
        "INSERT INTO dsu_r (id, rg, name) VALUES ('10', 'x', 'Ex'), ('20', 'y', 'Wy')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    // A set operation over a star keeps the fields no catalog declares.
    let rows = server
        .query_named_rows(
            "SELECT * FROM (SELECT *, n + 1 AS m FROM dsu_t) q \
             UNION SELECT * FROM (SELECT *, n + 1 AS m FROM dsu_t) p",
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in &rows {
        for field in ["id", "g", "n", "m"] {
            assert!(
                row.get(field).is_some_and(|v| !v.is_empty()),
                "{field}: {row:?}"
            );
        }
    }
    for (sql, expected) in [
        // A subquery in WHERE leaves the branch one relation.
        (
            "SELECT count(*) FROM (SELECT * FROM dsu_t WHERE g IN (SELECT rg FROM dsu_r) \
             UNION ALL SELECT * FROM dsu_t) q",
            vec![vec!["4"]],
        ),
        // The value of a scalar subquery beside a star, in a set operation.
        (
            "SELECT q.c FROM (SELECT *, (SELECT count(*) FROM dsu_r) AS c FROM dsu_t \
             UNION SELECT *, (SELECT count(*) FROM dsu_r) AS c FROM dsu_t) q",
            vec![vec!["2"], vec!["2"]],
        ),
        (
            "SELECT sum(t.n) AS g FROM dsu_t t WHERE t.g = 'x' GROUP BY t.g",
            vec![vec!["3"]],
        ),
    ] {
        let rows = server.query_rows(sql).await.expect(sql);
        assert_eq!(rows, expected, "{sql}");
    }
    // Neither collection declares `name`, so either one can hold it.
    for sql in [
        "SELECT name FROM dsu_t t JOIN dsu_r r ON r.rg = t.g",
        "SELECT q.name FROM (SELECT * FROM dsu_t t JOIN dsu_r r ON r.rg = t.g) q",
        "SELECT q.name FROM (SELECT * FROM dsu_t t JOIN dsu_r r ON r.rg = t.g) q LIMIT 1",
    ] {
        server.expect_error(sql, "42702").await;
    }
    let mut names = server
        .query_rows("SELECT q.name, q.n FROM (SELECT t.*, r.name FROM dsu_t t JOIN dsu_r r ON r.rg = t.g) q")
        .await
        .unwrap();
    names.sort();
    assert_eq!(names, vec![vec!["Ex", "3"], vec!["Wy", "7"]]);
    let mut branches = server
        .query_named_rows(
            "SELECT t.*, l.name FROM dsu_t t, LATERAL (SELECT r.name FROM dsu_r r WHERE r.rg = t.g) l \
             UNION ALL \
             SELECT t.*, l.name FROM dsu_t t, LATERAL (SELECT r.name FROM dsu_r r WHERE r.rg = t.g) l",
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get("name").cloned().unwrap_or_default())
        .collect::<Vec<_>>();
    branches.sort();
    assert_eq!(branches, ["Ex", "Ex", "Wy", "Wy"]);
}

/// The plan of a LATERAL subquery that reads the outer row scans one inner
/// relation. A second one is refused, and its join is never dropped.
#[tokio::test]
async fn a_correlated_lateral_refuses_an_inner_join() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION dsl_t (id INT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
        "CREATE COLLECTION dsl_r (rid INT PRIMARY KEY, rg TEXT) WITH (engine='document_strict')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
        .expect_error(
            "SELECT q.* FROM dsl_t o, LATERAL \
             (SELECT * FROM dsl_t t JOIN dsl_r r ON r.rg = t.g WHERE t.id = o.id) q",
            "one relation of its own",
        )
        .await;
}
