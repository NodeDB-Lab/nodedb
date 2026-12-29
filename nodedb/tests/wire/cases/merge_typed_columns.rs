// SPDX-License-Identifier: BUSL-1.1

//! `MERGE` and `UPDATE ... FROM` compute on the stored type of each column of
//! both sides: a decimal stays a number and an instant stays an instant.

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
async fn assignments_and_conditions_compute_on_stored_types() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless"] {
        for block in [false, true] {
            let (t, s) = (
                format!("mt_{engine}_{block}"),
                format!("ms_{engine}_{block}"),
            );
            let columns = "(id TEXT PRIMARY KEY, amount DECIMAL(12,2), ts TIMESTAMP)";
            for sql in [
                format!("CREATE COLLECTION {t} {columns} WITH (engine='{engine}')"),
                format!("CREATE COLLECTION {s} {columns} WITH (engine='{engine}')"),
                format!(
                    "INSERT INTO {t} (id, amount, ts) VALUES \
                     ('a', 12.16, TIMESTAMP '2024-01-01 00:00:00'), \
                     ('b', 10.00, TIMESTAMP '2024-01-01 00:00:00'), \
                     ('c', 10.00, TIMESTAMP '2024-01-01 00:00:00')"
                ),
                format!(
                    "INSERT INTO {s} (id, amount, ts) VALUES \
                     ('a', 1.50, TIMESTAMP '2024-02-01 00:00:00'), \
                     ('b', 0.50, TIMESTAMP '2024-02-01 00:00:00'), \
                     ('n', 2.50, TIMESTAMP '2024-02-01 00:00:00')"
                ),
            ] {
                server.exec(&sql).await.expect(&sql);
            }
            let statements = [
                format!(
                    "MERGE INTO {t} AS d USING {s} AS x ON d.id = x.id \
                     WHEN MATCHED AND x.amount + 0.05 > 1 THEN \
                     UPDATE SET amount = d.amount * 1.10, ts = d.ts + INTERVAL '1 hour' \
                     WHEN NOT MATCHED THEN INSERT (id, amount, ts) \
                     VALUES (x.id, x.amount + 0.05, x.ts + INTERVAL '1 hour')"
                ),
                format!(
                    "UPDATE {t} SET amount = {t}.amount + {s}.amount + 0.05 \
                     FROM {s} WHERE {t}.id = {s}.id AND {t}.id = 'b'"
                ),
            ];
            if block {
                server.exec("BEGIN").await.expect("begin");
            }
            for sql in &statements {
                server.exec(sql).await.expect(sql);
            }
            if block {
                server.exec("COMMIT").await.expect("commit");
            }
            assert_eq!(
                rows(
                    &server,
                    &format!("SELECT id, amount, ts FROM {t} ORDER BY id")
                )
                .await,
                [
                    "a|13.38|2024-01-01 01:00:00",
                    "b|10.55|2024-01-01 00:00:00",
                    "c|10.00|2024-01-01 00:00:00",
                    "n|2.55|2024-02-01 01:00:00",
                ],
                "{engine}, block {block}"
            );
        }
    }
}
