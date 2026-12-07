// SPDX-License-Identifier: BUSL-1.1

//! Wire regression: `UPSERT INTO t VALUES (...)` without an explicit column
//! list must return SQLSTATE `42601` without crashing the server.

use crate::harness::TestServer;
use tokio_postgres::types::Type;

async fn assert_syntax_error_42601(server: &TestServer, sql: &str) {
    let err = server
        .client
        .simple_query(sql)
        .await
        .expect_err(&format!("expected SQLSTATE 42601 for `{sql}`"));
    let db_err = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected DbError for `{sql}`, got: {err}"));
    assert_eq!(
        db_err.code().code(),
        "42601",
        "unexpected SQLSTATE for `{sql}`: {} ({})",
        db_err.code().code(),
        db_err.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upsert_without_column_list_returns_42601_and_keeps_server_alive() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION u_doc (id TEXT PRIMARY KEY, n INT)")
        .await
        .expect("create schemaless collection");
    server
        .exec("CREATE COLLECTION u_strict (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')")
        .await
        .expect("create strict collection");
    server
        .exec("CREATE COLLECTION u_kv (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')")
        .await
        .expect("create kv collection");
    server
        .exec("CREATE COLLECTION u_col (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')")
        .await
        .expect("create columnar collection");

    for sql in [
        "UPSERT INTO u_doc VALUES ('a', 1)",
        "upsert into u_doc values ('a', 1)",
        "UPSERT INTO u_doc VALUES ('a', 1), ('b', 2)",
        "UPSERT INTO u_strict VALUES ('a', 1)",
        "UPSERT INTO u_kv VALUES ('a', 1)",
        "UPSERT INTO u_col VALUES ('a', 1)",
        "UPSERT INTO u_missing VALUES ('a', 1)",
        "UPSERT INTO u_doc VALUES ('a', 1) RETURNING id",
        "/* (VALUES) */ UPSERT INTO u_doc VALUES ('a', 1)",
        "UPSERT INTO u_doc () VALUES ('a')",
        "UPSERT INTO u_doc (id VALUES ('a')",
        "UPSERT INTO u_doc ) ( VALUES ('a')",
        "UPSERT INTO u_doc (id) garbage VALUES ('a')",
    ] {
        assert_syntax_error_42601(&server, sql).await;
    }

    // Extended protocol (`UPSERT INTO` is routed as a DSL statement).
    let ext_err = match server
        .client
        .prepare_typed(
            "UPSERT INTO u_strict VALUES ($1, $2)",
            &[Type::TEXT, Type::INT8],
        )
        .await
    {
        Ok(stmt) => server
            .client
            .execute(&stmt, &[&"x", &42_i64])
            .await
            .expect_err("extended UPSERT without column list must return 42601"),
        Err(err) => err,
    };
    let ext_db_err = ext_err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected DbError on extended UPSERT, got: {ext_err}"));
    assert_eq!(ext_db_err.code().code(), "42601");

    // HTTP endpoint uses the same neutral DDL router.
    let (status, body) = server.http_query("UPSERT INTO u_doc VALUES ('a', 1)").await;
    assert!(
        !(200..300).contains(&status) || body.contains("\"error\"") || body.contains("42601"),
        "expected HTTP error on UPSERT without column list, got {status}: {body}"
    );

    // Server and connection remain healthy for subsequent valid UPSERT + SELECT.
    server
        .exec("UPSERT INTO u_strict (id, n) VALUES ('ok', 7)")
        .await
        .expect("valid UPSERT after error must succeed");
    let rows = server
        .query_text("SELECT n FROM u_strict WHERE id = 'ok'")
        .await
        .expect("SELECT after rejected UPSERTs must succeed");
    assert_eq!(rows, vec!["7"]);
}
