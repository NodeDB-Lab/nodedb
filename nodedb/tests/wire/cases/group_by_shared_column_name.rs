// SPDX-License-Identifier: BUSL-1.1

//! Two GROUP BY keys of one column name, from two relations of a join, each
//! keep their own value.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_key_reads_its_own_relation() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (t, u) = (format!("gst_{engine}"), format!("gsu_{engine}"));
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY, k TEXT) WITH (engine='{engine}')"),
            format!("CREATE COLLECTION {u} (id INT PRIMARY KEY, k TEXT) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, k) VALUES (1, 'a')"),
            format!("INSERT INTO {u} (id, k) VALUES (1, 'p'), (2, 'q'), (3, NULL)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let inner = format!("FROM {t} x JOIN {u} y ON x.id = y.id");
        let right = format!("FROM {t} x RIGHT JOIN {u} y ON x.id = y.id");
        for (sql, expected) in [
            (
                format!("SELECT x.k, y.k, count(*) {inner} GROUP BY x.k, y.k"),
                vec![vec!["a", "p", "1"]],
            ),
            (
                format!("SELECT y.k, x.k, count(*) {right} GROUP BY 1, 2 ORDER BY 1, 2"),
                vec![vec!["p", "a", "1"], vec!["q", "", "1"], vec!["", "", "1"]],
            ),
            (
                format!("SELECT x.k, y.k {right} GROUP BY x.k, y.k ORDER BY y.k DESC NULLS LAST"),
                vec![vec!["", "q"], vec!["a", "p"], vec!["", ""]],
            ),
            (
                format!("SELECT x.k AS a, y.k AS b {right} GROUP BY 1, 2 ORDER BY b"),
                vec![vec!["a", "p"], vec!["", "q"], vec!["", ""]],
            ),
            (
                format!("SELECT y.k, count(*) {right} GROUP BY x.k, y.k HAVING y.k = 'q'"),
                vec![vec!["q", "1"]],
            ),
            (
                format!(
                    "SELECT upper(y.k), coalesce(x.k, '-') {right} GROUP BY x.k, y.k ORDER BY 1"
                ),
                vec![vec!["P", "a"], vec!["Q", "-"], vec!["", "-"]],
            ),
            (
                format!(
                    "SELECT q.k FROM (SELECT y.k, count(*) AS n {right} GROUP BY x.k, y.k) q \
                     WHERE q.k > 'o' ORDER BY q.k"
                ),
                vec![vec!["p"], vec!["q"]],
            ),
            (
                format!("SELECT DISTINCT y.k {right} GROUP BY x.k, y.k ORDER BY y.k"),
                vec![vec!["p"], vec!["q"], vec![""]],
            ),
            (
                format!(
                    "SELECT x.k, y.k, count(*) {inner} GROUP BY ROLLUP (x.k, y.k) ORDER BY 3, 1, 2"
                ),
                vec![vec!["a", "p", "1"], vec!["a", "", "1"], vec!["", "", "1"]],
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
