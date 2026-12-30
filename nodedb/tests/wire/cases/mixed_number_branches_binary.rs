// SPDX-License-Identifier: BUSL-1.1

//! `coalesce` and CASE over a decimal and a float are float columns. A
//! binary client reads every row as a float, whichever branch the row took.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decimal_branch_of_a_float_column_is_sent_as_a_float() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("nb_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, d DECIMAL(10,2), f DOUBLE PRECISION) \
                 WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, d, f) VALUES (1, 1.50, 7.25), (2, NULL, 2.25)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for expr in ["coalesce(d, f)", "CASE WHEN id = 1 THEN d ELSE f END"] {
            let sql = format!("SELECT {expr} FROM {t} ORDER BY id");
            let binary: Vec<f64> = server
                .client
                .query(&sql, &[])
                .await
                .expect(&sql)
                .iter()
                .map(|row| row.get(0))
                .collect();
            assert_eq!(binary, [1.5, 2.25], "{engine}: {expr}");
            assert_eq!(
                server.query_text(&sql).await.expect(&sql),
                ["1.5", "2.25"],
                "{engine}: {expr} as text"
            );
        }
    }
}
