// SPDX-License-Identifier: BUSL-1.1

//! An expression over an aggregate reads the aggregate the plan computes,
//! whether or not the argument names its table.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expression_over_an_aggregate_takes_a_qualified_argument() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let c = format!("aqi_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {c} (id TEXT PRIMARY KEY, k TEXT, n INT) \
                 WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {c} (id, k, n) VALUES ('1','a',1), ('2','a',4), ('3','b',5)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (sql, expected) in [
            (format!("SELECT round(avg(o.n)) FROM {c} o"), vec!["3"]),
            (format!("SELECT round(avg({c}.n)) FROM {c}"), vec!["3"]),
            (format!("SELECT round(sum(o.n * 2)) FROM {c} o"), vec!["20"]),
            (
                format!("SELECT o.k, max(o.n) + 1 FROM {c} o GROUP BY o.k ORDER BY o.k"),
                vec!["a|5", "b|6"],
            ),
            (
                format!(
                    "SELECT upper(o.k), count(o.n) FILTER (WHERE o.n > 1) + 1 \
                     FROM {c} o GROUP BY o.k ORDER BY o.k"
                ),
                vec!["A|2", "B|2"],
            ),
            (
                format!(
                    "SELECT q.k, sum(q.n) * 2 FROM (SELECT k, n FROM {c}) q \
                     GROUP BY q.k ORDER BY 1"
                ),
                vec!["a|10", "b|10"],
            ),
            (
                format!(
                    "SELECT id FROM {c} WHERE n > (SELECT round(avg(o.n)) FROM {c} o) ORDER BY id"
                ),
                vec!["2", "3"],
            ),
        ] {
            let rows: Vec<String> = server
                .query_rows(&sql)
                .await
                .expect(&sql)
                .into_iter()
                .map(|row| row.join("|"))
                .collect();
            assert_eq!(rows, expected, "{sql}");
        }
    }
}
