// SPDX-License-Identifier: BUSL-1.1

//! Positional `ORDER BY` and `DISTINCT ON` items over shared output names:
//! `SELECT n AS id, id FROM o ORDER BY 2` sorts by the stored `id`, regardless
//! of the colliding alias on column 1.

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
async fn order_by_position_ignores_colliding_output_names() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("ord_pos_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, n INT, m INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, n, m) VALUES (1, 30, 200), (2, 10, 300), (3, 20, 100)"),
        ] {
            srv.exec(&sql).await.expect(&sql);
        }

        // Position 2 names stored `id`, not alias `n AS id`.
        assert_eq!(
            rows(&srv, &format!("SELECT n AS id, id FROM {t} ORDER BY 2")).await,
            ["30|1", "10|2", "20|3"],
            "{engine}: SELECT n AS id, id ORDER BY 2"
        );
        // Position 1 names `n AS id`, not stored `id`.
        assert_eq!(
            rows(&srv, &format!("SELECT n AS id, id FROM {t} ORDER BY 1")).await,
            ["10|2", "20|3", "30|1"],
            "{engine}: SELECT n AS id, id ORDER BY 1"
        );
        // Reversed order in SELECT list: position 1 is stored `id`, position 2 is `n AS id`.
        assert_eq!(
            rows(&srv, &format!("SELECT id, n AS id FROM {t} ORDER BY 1")).await,
            ["1|30", "2|10", "3|20"],
            "{engine}: SELECT id, n AS id ORDER BY 1"
        );
        assert_eq!(
            rows(&srv, &format!("SELECT id, n AS id FROM {t} ORDER BY 2")).await,
            ["2|10", "3|20", "1|30"],
            "{engine}: SELECT id, n AS id ORDER BY 2"
        );
        // Chained alias collision: position 2 (`n AS id`) must sort by `n`, not `m AS n`.
        assert_eq!(
            rows(
                &srv,
                &format!("SELECT id, n AS id, m AS n FROM {t} ORDER BY 2")
            )
            .await,
            ["2|10|300", "3|20|100", "1|30|200"],
            "{engine}: chained alias collision ORDER BY 2"
        );
        // Grouped query with shared output name.
        assert_eq!(
            rows(
                &srv,
                &format!("SELECT n AS id, id FROM {t} GROUP BY n, id ORDER BY 2")
            )
            .await,
            ["30|1", "10|2", "20|3"],
            "{engine}: GROUP BY ORDER BY 2"
        );
        // DISTINCT ON position 2 over shared output name.
        assert_eq!(
            rows(
                &srv,
                &format!("SELECT DISTINCT ON (2) n AS id, id FROM {t} ORDER BY 2, 1")
            )
            .await,
            ["30|1", "10|2", "20|3"],
            "{engine}: DISTINCT ON (2) ORDER BY 2, 1"
        );
    }
}
