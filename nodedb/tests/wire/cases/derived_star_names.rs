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
                format!("SELECT q.m, q.id FROM (SELECT *, n AS m FROM {t}) q WHERE q.m > 5"),
                vec![vec!["7", "2"]],
            ),
            (
                format!("SELECT q.id FROM (SELECT *, n AS m FROM {t}) q ORDER BY q.m DESC"),
                vec![vec!["2"], vec!["1"]],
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
