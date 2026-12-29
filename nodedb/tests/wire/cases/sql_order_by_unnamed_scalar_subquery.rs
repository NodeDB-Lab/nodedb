// SPDX-License-Identifier: BUSL-1.1

//! Positional `ORDER BY 1` over unaliased SELECT-list scalar and `EXISTS`
//! subquery expressions resolves cleanly and sorts on every engine.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_position_sorts_unnamed_scalar_and_exists_items() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("ord_sq_t_{engine}");
        let u = format!("ord_sq_u_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, n INT, a INT, k BOOL) WITH (engine='{engine}')"
            ),
            format!(
                "CREATE COLLECTION {u} (id INT PRIMARY KEY, a INT, k BOOL) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, n, a, k) VALUES (1, 20, 10, true), (2, 10, 20, false)"),
            format!("INSERT INTO {u} (id, a, k) VALUES (1, 10, true)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }

        let scalar_sql = format!("SELECT (n > (SELECT min(n) FROM {t})) FROM {t} ORDER BY 1");
        assert_eq!(
            server.query_text(&scalar_sql).await.expect(&scalar_sql),
            vec!["f", "t"],
            "{scalar_sql}"
        );

        let exists_join_sql = format!(
            "SELECT CASE WHEN (NOT EXISTS (SELECT 1 FROM {u} z WHERE z.a = x.a AND z.k)) \
             THEN nullif(-1, y.a) ELSE length('x') END \
             FROM {t} x LEFT JOIN {u} y ON x.id = y.id ORDER BY 1"
        );
        assert_eq!(
            server
                .query_text(&exists_join_sql)
                .await
                .expect(&exists_join_sql),
            vec!["-1", "1"],
            "{exists_join_sql}"
        );
    }
}
