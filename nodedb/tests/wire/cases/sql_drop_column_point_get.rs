// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying primary-key point lookups omit columns removed by
//! `ALTER COLLECTION ... DROP COLUMN`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn point_get_after_drop_column_omits_dropped_field() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION drop_pg_docs (id TEXT PRIMARY KEY, title TEXT, n INT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create strict collection");
    srv.exec("INSERT INTO drop_pg_docs (id, title, n) VALUES ('A', 'old', 1)")
        .await
        .expect("insert pre-drop row");
    srv.exec("ALTER COLLECTION drop_pg_docs DROP COLUMN title")
        .await
        .expect("drop column");

    let scan_cols = srv
        .query_column_names("SELECT * FROM drop_pg_docs")
        .await
        .expect("scan columns");
    let point_cols = srv
        .query_column_names("SELECT * FROM drop_pg_docs WHERE id = 'A'")
        .await
        .expect("point get columns");
    assert_eq!(scan_cols, vec!["id", "n"]);
    assert_eq!(point_cols, vec!["id", "n"]);

    let point_rows = srv
        .query_rows("SELECT * FROM drop_pg_docs WHERE id = 'A'")
        .await
        .expect("point get rows");
    assert_eq!(point_rows, vec![vec!["A".to_string(), "1".to_string()]]);
}
