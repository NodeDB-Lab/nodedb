// SPDX-License-Identifier: BUSL-1.1

//! A set operation announces the type that holds the values of every branch.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_set_operation_announces_the_common_type_of_its_branches() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("so_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, i INT, b BIGINT, d DECIMAL(10,2), \
                 f DOUBLE PRECISION) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, i, b, d, f) VALUES (1, 7, 3000000000, 1.50, 2.5)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (sql, ty, expected) in [
            (
                format!("SELECT i FROM {t} UNION ALL SELECT f FROM {t}"),
                "float8",
                ["2.5", "7"],
            ),
            (
                format!("SELECT i FROM {t} UNION ALL SELECT d FROM {t}"),
                "numeric",
                ["1.50", "7"],
            ),
            (
                format!("SELECT i FROM {t} UNION ALL SELECT b FROM {t}"),
                "int8",
                ["3000000000", "7"],
            ),
            (
                format!("SELECT f FROM {t} UNION ALL SELECT i FROM {t}"),
                "float8",
                ["2.5", "7"],
            ),
        ] {
            let statement = server.client.prepare(&sql).await.expect(&sql);
            assert_eq!(statement.columns()[0].type_().name(), ty, "{engine}: {sql}");
            let mut rows = server.query_text(&sql).await.expect(&sql);
            rows.sort();
            assert_eq!(rows, expected, "{engine}: {sql}");
        }
        let floats: Vec<f64> = server
            .client
            .query(
                &format!("SELECT i FROM {t} UNION ALL SELECT f FROM {t}"),
                &[],
            )
            .await
            .expect("binary floats")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(floats.iter().sum::<f64>(), 9.5, "{engine}");
    }
    for (sql, ty, expected) in [
        ("SELECT 1 UNION ALL SELECT 2.5", "numeric", ["1", "2.5"]),
        (
            "SELECT 1 UNION ALL SELECT 3000000000",
            "int8",
            ["1", "3000000000"],
        ),
    ] {
        let statement = server.client.prepare(sql).await.expect(sql);
        assert_eq!(statement.columns()[0].type_().name(), ty, "{sql}");
        let mut rows = server.query_text(sql).await.expect(sql);
        rows.sort();
        assert_eq!(rows, expected, "{sql}");
    }
}
