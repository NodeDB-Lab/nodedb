// SPDX-License-Identifier: BUSL-1.1

//! Arithmetic over a declared `TEXT` column is refused. A schemaless field
//! keeps its dynamic reading.

use crate::harness::TestServer;

#[tokio::test]
async fn arithmetic_over_a_declared_text_column_is_refused() {
    let server = TestServer::start().await;
    for (name, engine) in [
        ("ta_strict", "document_strict"),
        ("ta_columnar", "columnar"),
        ("ta_kv", "kv"),
    ] {
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, s TEXT, n INT) WITH (engine='{engine}')"
            ))
            .await
            .unwrap();
        server
            .exec(&format!(
                "INSERT INTO {name} (id, s, n) VALUES ('a', '5', 1)"
            ))
            .await
            .unwrap();
        for expr in ["s + 1", "s * n", "s + s", "-s", "s - '1'"] {
            let sql = format!("SELECT {expr} FROM {name}");
            let err = server.query_text(&sql).await.expect_err(&sql);
            assert!(err.contains("SQLSTATE 42883"), "{sql}: {err}");
        }
        let sql = format!("UPDATE {name} SET n = s + 1 WHERE id = 'a'");
        let err = server.exec(&sql).await.expect_err(&sql);
        assert!(err.contains("SQLSTATE 42883"), "{sql}: {err}");
        let sql = format!("SELECT n + 'abc' FROM {name}");
        let err = server.query_text(&sql).await.expect_err(&sql);
        assert!(err.contains("SQLSTATE 22P02"), "{sql}: {err}");
        let sum = server
            .query_text(&format!("SELECT n + '5' FROM {name}"))
            .await
            .unwrap();
        assert_eq!(sum, ["6"], "{name}");
    }
}

#[tokio::test]
async fn arithmetic_over_a_schemaless_text_field_is_read_as_a_number() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ta_schemaless")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ta_schemaless (id, s) VALUES ('a', '5')")
        .await
        .unwrap();
    let sum = server
        .query_text("SELECT s + 1 FROM ta_schemaless")
        .await
        .unwrap();
    assert_eq!(sum, ["6"]);
}
