// SPDX-License-Identifier: BUSL-1.1

use crate::harness::TestServer;

#[tokio::test]
async fn bytea_hex_literals_store_decoded_bytes_across_engines() {
    let srv = TestServer::start().await;

    for (table, with_clause) in [
        ("bytea_strict", "WITH (engine = 'document_strict')"),
        ("bytea_col", "WITH (engine = 'columnar')"),
        ("bytea_kv", "WITH (engine = 'kv')"),
    ] {
        srv.exec(&format!(
            "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, b BYTEA) {with_clause}"
        ))
        .await
        .expect("create");

        srv.exec(&format!(
            "INSERT INTO {table} (id, b) VALUES ('k1', '\\x6162'), ('k2', '\\X6364'), ('k3', X'6162')"
        ))
        .await
        .expect("insert");

        let rows = srv
            .query_rows(&format!(
                "SELECT id FROM {table} WHERE b = X'6162' ORDER BY id"
            ))
            .await
            .expect("select");
        assert_eq!(rows, vec![vec!["k1"], vec!["k3"]], "table {table}");

        srv.expect_error(
            &format!("INSERT INTO {table} (id, b) VALUES ('bad', '\\xzz')"),
            "22P02",
        )
        .await;
    }
}
