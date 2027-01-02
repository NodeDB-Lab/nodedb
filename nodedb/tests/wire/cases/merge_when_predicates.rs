// SPDX-License-Identifier: BUSL-1.1

//! MERGE `WHEN ... AND` predicates over source-qualified columns and
//! expressions comparing target and source columns with shared names.

use crate::harness::TestServer;

async fn setup_pair(server: &TestServer, tgt: &str, src: &str, engine: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {tgt} (id TEXT PRIMARY KEY, n INT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE COLLECTION {src} (id TEXT PRIMARY KEY, n INT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {tgt} (id, n) VALUES ('a', 1), ('b', 2), ('d', NULL)"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {src} (id, n) VALUES ('a', 10), ('b', 0), ('d', 40), ('f', 60), ('g', NULL)"
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn merge_when_not_matched_and_matched_expr_predicates() {
    let server = TestServer::start().await;

    for (tag, engine) in [("strict", "document_strict"), ("sl", "document_schemaless")] {
        let tgt = format!("mt_{tag}");
        let src = format!("ms_{tag}");
        setup_pair(&server, &tgt, &src, engine).await;

        server
            .exec(&format!(
                "MERGE INTO {tgt} AS t USING {src} AS s ON t.id = s.id \
                 WHEN NOT MATCHED AND s.n IS NOT NULL THEN INSERT (id, n) VALUES (s.id, s.n)"
            ))
            .await
            .unwrap();
        let after_insert = server
            .query_rows(&format!("SELECT id, n FROM {tgt} ORDER BY id"))
            .await
            .unwrap();
        assert_eq!(
            after_insert,
            vec![
                vec!["a", "1"],
                vec!["b", "2"],
                vec!["d", ""],
                vec!["f", "60"],
            ],
            "{engine}: WHEN NOT MATCHED AND s.n IS NOT NULL"
        );

        server
            .exec(&format!(
                "MERGE INTO {tgt} AS t USING {src} AS s ON t.id = s.id \
                 WHEN MATCHED AND coalesce(t.n, 0) < coalesce(s.n, 0) THEN UPDATE SET n = s.n"
            ))
            .await
            .unwrap();
        let after_update = server
            .query_rows(&format!("SELECT id, n FROM {tgt} ORDER BY id"))
            .await
            .unwrap();
        assert_eq!(
            after_update,
            vec![
                vec!["a", "10"],
                vec!["b", "2"],
                vec!["d", "40"],
                vec!["f", "60"],
            ],
            "{engine}: WHEN MATCHED AND coalesce(t.n, 0) < coalesce(s.n, 0)"
        );
    }
}

#[tokio::test]
async fn merge_when_predicates_inside_transaction() {
    let server = TestServer::start().await;
    setup_pair(&server, "mt_txn", "ms_txn", "document_strict").await;

    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "MERGE INTO mt_txn AS t USING ms_txn AS s ON t.id = s.id \
             WHEN MATCHED AND coalesce(t.n, 0) < coalesce(s.n, 0) THEN UPDATE SET n = s.n \
             WHEN NOT MATCHED AND coalesce(s.n, 0) > 10 THEN INSERT (id, n) VALUES (s.id, s.n)",
        )
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let rows = server
        .query_rows("SELECT id, n FROM mt_txn ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["a", "10"],
            vec!["b", "2"],
            vec!["d", "40"],
            vec!["f", "60"],
        ]
    );
}
