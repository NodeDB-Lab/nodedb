// SPDX-License-Identifier: BUSL-1.1

//! `MIN`, `MAX`, window `MIN`/`MAX`, `GREATEST`, and `LEAST` order `TEXT`
//! values lexicographically rather than as numbers.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_min_max_window_and_greatest_least_order_lexicographically() {
    let server = TestServer::start().await;
    assert_eq!(
        server
            .query_text_joined("SELECT greatest('10', '9'), least('10', '9')")
            .await
            .expect("constant greatest/least"),
        vec!["9\t10"]
    );

    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("txt_ext_{engine}");
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY, s TEXT) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, s) VALUES (1, '10'), (2, '9')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }

        let agg_sql = format!("SELECT min(s), max(s) FROM {t}");
        assert_eq!(
            server.query_text_joined(&agg_sql).await.expect(&agg_sql),
            vec!["10\t9"],
            "{agg_sql}"
        );

        let win_sql = format!(
            "SELECT id, min(s) OVER (), max(s) OVER (), greatest(s, '9'), least(s, '9') \
             FROM {t} ORDER BY id"
        );
        assert_eq!(
            server.query_text_joined(&win_sql).await.expect(&win_sql),
            vec!["1\t10\t9\t9\t10", "2\t10\t9\t9\t9"],
            "{win_sql}"
        );
    }
}
