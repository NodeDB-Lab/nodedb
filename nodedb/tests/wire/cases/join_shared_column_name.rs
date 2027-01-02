// SPDX-License-Identifier: BUSL-1.1

//! A qualified column of a join reads its own relation in an aggregate and in
//! ORDER BY, also when the other relation has a column of the same name.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregates_and_sort_keys_read_their_own_relation() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let (t, u) = (format!("jst_{engine}"), format!("jsu_{engine}"));
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, k TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "CREATE COLLECTION {u} (id INT PRIMARY KEY, k TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, k, n) VALUES (1, 'a', 1), (2, 'b', 2), (3, 'b', 3)"),
            format!("INSERT INTO {u} (id, k, n) VALUES (1, 'p', 10), (2, 'q', 20), (4, NULL, 40)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let left = format!("FROM {t} x LEFT JOIN {u} y ON x.id = y.id");
        for (sql, expected) in [
            (
                format!("SELECT sum(x.n), sum(y.n) {left}"),
                vec![vec!["6", "30"]],
            ),
            (
                format!(
                    "SELECT x.k, sum(x.n), sum(y.n), count(y.k), count(x.k), max(y.k) {left} \
                     GROUP BY x.k ORDER BY 1"
                ),
                vec![
                    vec!["a", "1", "10", "1", "1", "p"],
                    vec!["b", "5", "20", "1", "2", "q"],
                ],
            ),
            (
                format!("SELECT x.k, sum(x.n) AS n {left} GROUP BY x.k ORDER BY sum(y.n) DESC"),
                vec![vec!["b", "5"], vec!["a", "1"]],
            ),
            (
                format!("SELECT x.k, sum(x.n) {left} GROUP BY x.k HAVING sum(y.n) < 15"),
                vec![vec!["a", "1"]],
            ),
            (
                format!("SELECT sum(x.n) + sum(y.n) {left}"),
                vec![vec!["36"]],
            ),
            (
                format!(
                    "SELECT sum(x.n) FILTER (WHERE x.k = 'a'), sum(y.n) FILTER (WHERE x.k = 'a') \
                     {left}"
                ),
                vec![vec!["1", "10"]],
            ),
            (
                format!("SELECT DISTINCT x.k, y.k {left} GROUP BY x.k, y.k ORDER BY 1, 2"),
                vec![vec!["a", "p"], vec!["b", "q"], vec!["b", ""]],
            ),
            (
                format!(
                    "SELECT DISTINCT ON (x.k) y.k AS b, x.k AS a {left} GROUP BY x.k, y.k \
                     ORDER BY x.k, y.k"
                ),
                vec![vec!["p", "a"], vec!["q", "b"]],
            ),
            (
                format!(
                    "SELECT DISTINCT ON (k) k AS z, n FROM {t} GROUP BY k, n ORDER BY k, n DESC"
                ),
                vec![vec!["a", "1"], vec!["b", "3"]],
            ),
            (
                format!("SELECT x.k {left} ORDER BY y.k DESC NULLS LAST, x.k"),
                vec![vec!["b"], vec!["a"], vec!["b"]],
            ),
            (
                format!("SELECT x.id AS k {left} ORDER BY y.k DESC NULLS LAST"),
                vec![vec!["2"], vec!["1"], vec!["3"]],
            ),
            (
                format!("SELECT x.k AS k, x.id {left} ORDER BY x.k DESC, x.id"),
                vec![vec!["b", "2"], vec!["b", "3"], vec!["a", "1"]],
            ),
            (
                format!("SELECT x.k AS k {left} ORDER BY x.k DESC, y.n LIMIT 1"),
                vec![vec!["b"]],
            ),
        ] {
            assert_eq!(
                server.query_rows(&sql).await.expect(&sql),
                expected,
                "{engine}: {sql}"
            );
        }
    }
}

/// A row of one side alone holds the USING column in that side only. The next
/// `USING` join compares the merged column, as the SELECT list reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn using_after_a_full_join_compares_the_merged_column() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let (t, u) = (format!("juf_{engine}"), format!("jug_{engine}"));
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY, n INT) WITH (engine='{engine}')"),
            format!("CREATE COLLECTION {u} (id INT PRIMARY KEY, n INT) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, n) VALUES (1, 1), (3, 3)"),
            format!("INSERT INTO {u} (id, n) VALUES (1, 10), (4, 40)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let all = vec![vec!["1", "10"], vec!["3", ""], vec!["4", "40"]];
        let matched = vec![vec!["1", "10"], vec!["4", "40"]];
        for (join, expected) in [
            ("LEFT JOIN", &all),
            ("FULL JOIN", &all),
            ("JOIN", &matched),
            ("RIGHT JOIN", &matched),
        ] {
            let sql = format!(
                "SELECT id, z.n FROM {t} x FULL JOIN {u} y USING (id) {join} {u} z USING (id) \
                 ORDER BY 1"
            );
            assert_eq!(
                &server.query_rows(&sql).await.expect(&sql),
                expected,
                "{engine}: {sql}"
            );
        }
    }
}
