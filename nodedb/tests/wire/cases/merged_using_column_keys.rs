// SPDX-License-Identifier: BUSL-1.1

//! The bare column a `FULL JOIN ... USING` merges holds the value of
//! whichever side has a row, also as the operand of `IN` and of a later ON.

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
async fn a_merged_column_matches_rows_of_either_side() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = |name: &str| format!("mu_{name}_{engine}");
        let (a, b, c) = (t("a"), t("b"), t("c"));
        for sql in [
            format!("CREATE COLLECTION {a} (id INT PRIMARY KEY, k INT) WITH (engine='{engine}')"),
            format!("CREATE COLLECTION {b} (id INT PRIMARY KEY, k INT) WITH (engine='{engine}')"),
            format!(
                "CREATE COLLECTION {c} (id INT PRIMARY KEY, k INT, m INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {a} (id, k) VALUES (1, 1), (2, 2)"),
            format!("INSERT INTO {b} (id, k) VALUES (1, 2), (2, 9)"),
            format!("INSERT INTO {c} (id, k, m) VALUES (1, 1, 10), (2, 9, 11)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let joined = format!("{a} a FULL JOIN {b} b USING (k)");
        assert_eq!(
            rows(
                &server,
                &format!("SELECT k FROM {joined} WHERE k IN (SELECT c.k FROM {c} c) ORDER BY k")
            )
            .await,
            ["1", "9"],
            "{engine} IN"
        );
        assert_eq!(
            rows(
                &server,
                &format!(
                    "SELECT k FROM {joined} WHERE k NOT IN (SELECT c.k FROM {c} c) ORDER BY k"
                )
            )
            .await,
            ["2"],
            "{engine} NOT IN"
        );
        assert_eq!(
            rows(
                &server,
                &format!(
                    "SELECT k, coalesce(q.m, 0) FROM {joined} \
                     LEFT JOIN (SELECT c.k AS ck, c.m FROM {c} c) q ON q.ck = k ORDER BY k"
                )
            )
            .await,
            ["1|10", "2|0", "9|11"],
            "{engine} ON"
        );
    }
}
