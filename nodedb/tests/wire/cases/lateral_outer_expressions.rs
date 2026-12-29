// SPDX-License-Identifier: BUSL-1.1

//! An outer column inside an expression of a LATERAL WHERE reads the outer
//! row, also when the inner relation has a column of the same name.

use crate::harness::TestServer;

async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .expect(sql)
        .into_iter()
        .map(|row| row.join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outer_column_in_an_expression_reads_the_outer_row() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless"] {
        let (a, b) = (format!("lo_{engine}"), format!("li_{engine}"));
        for sql in [
            format!(
                "CREATE COLLECTION {a} (id INT PRIMARY KEY, k INT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "CREATE COLLECTION {b} (id INT PRIMARY KEY, k INT, n INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {a} (id, k, n) VALUES (1, 1, 10), (2, 2, 20)"),
            format!("INSERT INTO {b} (id, k, n) VALUES (1, 1, 5), (3, 2, 25)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (predicate, expected) in [
            ("b.k = a.k + 0", vec!["1|1", "2|3"]),
            ("b.k + 0 = a.k", vec!["1|1", "2|3"]),
            ("b.n > a.n + 1", vec!["1|3", "2|3"]),
            ("b.k IN (a.k, 9)", vec!["1|1", "2|3"]),
            ("b.n BETWEEN a.n AND a.n + 10", vec!["2|3"]),
            ("coalesce(b.k, 0) = coalesce(a.k, 0)", vec!["1|1", "2|3"]),
            ("b.k = a.k OR b.n = a.n + 15", vec!["1|1", "1|3", "2|3"]),
            (
                "CASE WHEN a.id = 1 THEN b.k = 2 ELSE b.k = 1 END",
                vec!["1|3", "2|1"],
            ),
        ] {
            let sql = format!(
                "SELECT a.id, q.id FROM {a} a, LATERAL (SELECT b.id FROM {b} b WHERE {predicate}) q \
                 ORDER BY 1, 2"
            );
            assert_eq!(rows(&server, &sql).await, expected, "{engine}: {predicate}");
        }
    }
}
