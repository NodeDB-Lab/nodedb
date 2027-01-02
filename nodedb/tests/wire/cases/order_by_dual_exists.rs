// SPDX-License-Identifier: BUSL-1.1

//! `ORDER BY 1, 2` over two `EXISTS` (or duplicate-named) columns sorts by both
//! columns across `document_strict`, `document_schemaless`, `columnar`, and `kv`.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_positional_dual_exists_sorts_both_keys() {
    let server = TestServer::start().await;

    for engine in ENGINES {
        let e1 = format!("de1_{engine}");
        let e2 = format!("de2_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {e1} (id INT PRIMARY KEY, a INT) WITH (engine='{engine}')"
            ))
            .await
            .expect("create e1");
        server
            .exec(&format!(
                "INSERT INTO {e1} (id, a) VALUES (1, 1), (2, 2), (3, 1)"
            ))
            .await
            .expect("insert e1");
        server
            .exec(&format!(
                "CREATE COLLECTION {e2} (id INT PRIMARY KEY, a INT) WITH (engine='{engine}')"
            ))
            .await
            .expect("create e2");
        server
            .exec(&format!("INSERT INTO {e2} (id, a) VALUES (1, 1)"))
            .await
            .expect("insert e2");

        let cases = [
            (
                format!(
                    "SELECT EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.a), \
                            EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.id) \
                     FROM {e1} x ORDER BY 1, 2"
                ),
                vec![vec!["f", "f"], vec!["t", "f"], vec!["t", "t"]],
            ),
            (
                format!(
                    "SELECT EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.a), \
                            EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.id) \
                     FROM {e1} x ORDER BY 1 DESC, 2 DESC"
                ),
                vec![vec!["t", "t"], vec!["t", "f"], vec!["f", "f"]],
            ),
            (
                format!(
                    "SELECT EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.a) AS flag, \
                            EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.id) AS flag \
                     FROM {e1} x ORDER BY 1, 2"
                ),
                vec![vec!["f", "f"], vec!["t", "f"], vec!["t", "t"]],
            ),
            (
                format!(
                    "SELECT DISTINCT EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.a), \
                                     EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.id) \
                     FROM {e1} x ORDER BY 1, 2"
                ),
                vec![vec!["f", "f"], vec!["t", "f"], vec!["t", "t"]],
            ),
            (
                format!(
                    "SELECT EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.a), \
                            EXISTS (SELECT 1 FROM {e2} z WHERE z.a = x.id) \
                     FROM {e1} x GROUP BY x.id, x.a ORDER BY 1, 2"
                ),
                vec![vec!["f", "f"], vec!["t", "f"], vec!["t", "t"]],
            ),
        ];

        for (sql, expected) in cases {
            let rows = server.query_rows(&sql).await.expect(&sql);
            assert_eq!(rows, expected, "{engine}: {sql}");
        }
    }
}
