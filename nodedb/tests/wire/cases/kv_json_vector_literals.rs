// SPDX-License-Identifier: BUSL-1.1

use crate::harness::TestServer;

#[tokio::test]
async fn kv_json_and_vector_text_literals_store_typed_values() {
    let srv = TestServer::start().await;

    for (table, with_clause) in [
        ("jv_kv", "WITH (engine = 'kv')"),
        ("jv_strict", "WITH (engine = 'document_strict')"),
        ("jv_col", "WITH (engine = 'columnar')"),
    ] {
        srv.exec(&format!(
            "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, j JSON, emb VECTOR(2)) {with_clause}"
        ))
        .await
        .expect("create");

        srv.exec(&format!(
            "INSERT INTO {table} (id, j, emb) VALUES ('a', '{{\"x\":1}}', '[1.0,2.0]')"
        ))
        .await
        .expect("insert");

        let rows = srv
            .query_rows(&format!("SELECT j, emb FROM {table} WHERE id = 'a'"))
            .await
            .expect("select");
        assert_eq!(rows.len(), 1, "table {table}");
        assert_eq!(rows[0][0], "{\"x\":1}", "table {table}");
        assert!(
            rows[0][1] == "{1,2}" || rows[0][1] == "[1.0,2.0]",
            "unexpected vector text for table {table}: {}",
            rows[0][1]
        );

        assert!(
            srv.exec(&format!(
                "INSERT INTO {table} (id, j) VALUES ('badj', '{{bad')"
            ))
            .await
            .is_err(),
            "invalid json must fail on table {table}"
        );

        assert!(
            srv.exec(&format!(
                "INSERT INTO {table} (id, emb) VALUES ('baddim', '[1.0,2.0,3.0]')"
            ))
            .await
            .is_err(),
            "wrong vector dim must fail on table {table}"
        );
    }
}
