// SPDX-License-Identifier: BUSL-1.1

//! Two grouped queries that differ only in where NULL sorts. Each gets its own
//! answer, not the cached answer of the other.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cached_group_order_does_not_answer_another_null_order() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "columnar", "kv"] {
        let table = format!("null_order_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, g TEXT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {table} (id, g) VALUES ('a', 'x'), ('b', NULL), ('c', 'y')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let last = vec!["x|1", "y|1", "NULL|1"];
        let first = vec!["NULL|1", "x|1", "y|1"];
        // Each order runs again after the other one filled the cache.
        for (nulls, expected) in [
            ("", &last),
            (" NULLS FIRST", &first),
            (" NULLS LAST", &last),
            (" NULLS FIRST", &first),
        ] {
            let grouped =
                format!("SELECT g, count(*) AS c FROM {table} GROUP BY g ORDER BY g{nulls}");
            let rows: Vec<String> = server
                .query_rows(&grouped)
                .await
                .expect(&grouped)
                .iter()
                .map(|row| {
                    let key = if row[0].is_empty() { "NULL" } else { &row[0] };
                    format!("{key}|{}", row[1])
                })
                .collect();
            assert_eq!(&rows, expected, "{grouped}");
        }
    }
}
