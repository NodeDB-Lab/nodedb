// SPDX-License-Identifier: BUSL-1.1

//! Unaliased aggregates carrying uppercase string literals preserve literal
//! case across canonical keys, column bindings, and result projection.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_uppercase_string_literals_plan_and_evaluate() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("agg_lit_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, st TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, st, n) VALUES (1, 'ACTIVE', 10), (2, 'ACTIVE', 25), (3, 'closed', 99)"
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }

        let sum_case = format!("SELECT sum(CASE WHEN st = 'ACTIVE' THEN n ELSE 0 END) FROM {t}");
        assert_eq!(
            server.query_text(&sum_case).await.expect(&sum_case),
            vec!["35"],
            "{sum_case}"
        );

        let filter_count = format!("SELECT count(*) FILTER (WHERE st = 'ACTIVE') FROM {t}");
        assert_eq!(
            server.query_text(&filter_count).await.expect(&filter_count),
            vec!["2"],
            "{filter_count}"
        );

        let concat_agg = format!("SELECT count(st || 'B'), max(st || 'B') FROM {t}");
        assert_eq!(
            server
                .query_text_joined(&concat_agg)
                .await
                .expect(&concat_agg),
            vec!["3\tclosedB"],
            "{concat_agg}"
        );

        let distinct_len = format!("SELECT count(DISTINCT length('B')) FROM {t}");
        assert_eq!(
            server.query_text(&distinct_len).await.expect(&distinct_len),
            vec!["1"],
            "{distinct_len}"
        );

        let grouped_paren =
            format!("SELECT st, count(('ab' || 'B')) FROM {t} GROUP BY st ORDER BY st");
        assert_eq!(
            server
                .query_text_joined(&grouped_paren)
                .await
                .expect(&grouped_paren),
            vec!["ACTIVE\t2", "closed\t1"],
            "{grouped_paren}"
        );

        let quoted_alias = format!("SELECT sum(n) AS \"SUM(N)\" FROM {t}");
        assert_eq!(
            server.query_text(&quoted_alias).await.expect(&quoted_alias),
            vec!["134"],
            "{quoted_alias}"
        );
    }
}
