// SPDX-License-Identifier: BUSL-1.1

//! `ORDER BY` on a renamed join column placed beside a side star (`x.*`) sorts
//! by the underlying qualified column across engines.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_star_with_renamed_column_honors_order_by() {
    let server = TestServer::start().await;

    for engine in ENGINES {
        let j1 = format!("jsr1_{engine}");
        let j2 = format!("jsr2_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {j1} (id INT PRIMARY KEY, k TEXT, n INT) WITH (engine='{engine}')"
            ))
            .await
            .expect("create j1");
        server
            .exec(&format!(
                "CREATE COLLECTION {j2} (id INT PRIMARY KEY, k TEXT, n INT) WITH (engine='{engine}')"
            ))
            .await
            .expect("create j2");
        server
            .exec(&format!(
                "INSERT INTO {j1} (id, k, n) VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)"
            ))
            .await
            .expect("insert j1");
        server
            .exec(&format!(
                "INSERT INTO {j2} (id, k, n) VALUES (1, 'z', 300), (2, 'y', 100), (3, 'x', 200)"
            ))
            .await
            .expect("insert j2");

        let asc = server
            .query_rows(&format!(
                "SELECT x.*, y.n AS yn FROM {j1} x JOIN {j2} y ON x.id = y.id ORDER BY yn ASC"
            ))
            .await
            .expect("asc");
        assert_eq!(
            asc,
            vec![
                vec!["2", "b", "20", "100"],
                vec!["3", "c", "30", "200"],
                vec!["1", "a", "10", "300"],
            ],
            "{engine} ASC"
        );

        let desc = server
            .query_rows(&format!(
                "SELECT x.*, y.n AS yn FROM {j1} x JOIN {j2} y ON x.id = y.id ORDER BY yn DESC"
            ))
            .await
            .expect("desc");
        assert_eq!(
            desc,
            vec![
                vec!["1", "a", "10", "300"],
                vec!["3", "c", "30", "200"],
                vec!["2", "b", "20", "100"],
            ],
            "{engine} DESC"
        );

        let expr_sort = server
            .query_rows(&format!(
                "SELECT x.id, y.n AS yn FROM {j1} x JOIN {j2} y ON x.id = y.id ORDER BY yn + 1 ASC"
            ))
            .await
            .expect("expr sort");
        assert_eq!(
            expr_sort,
            vec![vec!["2", "100"], vec!["3", "200"], vec!["1", "300"]],
            "{engine} yn + 1 ASC"
        );
    }
}
