// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for built-in function argument type checking, untyped literal
//! coercion, NULL propagation, and schemaless dynamic row handling.

use crate::harness::TestServer;

async fn sql_error_code(srv: &TestServer, sql: &str) -> String {
    let err = srv
        .client
        .simple_query(sql)
        .await
        .expect_err("expected SQL error");
    err.as_db_error()
        .unwrap_or_else(|| panic!("{sql}: expected db error, got {err}"))
        .code()
        .code()
        .to_string()
}

async fn seed_typed_engines(srv: &TestServer) {
    for (name, engine) in [
        ("f_strict", "document_strict"),
        ("f_schemaless", "document_schemaless"),
        ("f_columnar", "columnar"),
        ("f_kv", "kv"),
    ] {
        srv.exec(&format!(
            "CREATE COLLECTION {name} (id INT PRIMARY KEY, g TEXT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap();
        srv.exec(&format!(
            "INSERT INTO {name} (id, g) VALUES (1, 'a'), (2, 'b')"
        ))
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_type_arguments_error_across_engines_and_families() {
    let srv = TestServer::start().await;
    seed_typed_engines(&srv).await;

    for tbl in ["f_strict", "f_schemaless", "f_columnar", "f_kv"] {
        for expr in [
            "upper(id)",
            "abs(g)",
            "is_nanoid(id)",
            "uuid_version(id)",
            "id_type(id)",
            "extract('year', id)",
            "time_bucket(id, 300)",
            "array_length(id)",
            "array_contains(id, 'a')",
            "json_extract(id, '$.a')",
            "json_exists(g, id)",
            "json_merge(id, g)",
            "pg_to_tsvector('english', id)",
            "st_geohash(g, g, 6)",
            "st_x(id)",
        ] {
            let sql = format!("SELECT {expr} FROM {tbl} WHERE id = 1");
            let code = sql_error_code(&srv, &sql).await;
            assert!(
                code == "42883" || code == "22000" || code == "22P02",
                "{sql} returned unexpected SQLSTATE {code}"
            );
        }

        for agg in ["sum(g)", "avg(g)"] {
            let sql = format!("SELECT {agg} FROM {tbl}");
            assert_eq!(sql_error_code(&srv, &sql).await, "42883", "{sql}");
        }

        let rows = srv
            .query_text(&format!("SELECT nullif(id, '1') FROM {tbl} WHERE id = 1"))
            .await
            .expect("nullif(int, '1') coerces");
        assert_eq!(
            rows,
            vec!["".to_string()],
            "nullif must return NULL on {tbl}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn untyped_literals_coerce_and_null_propagates() {
    let srv = TestServer::start().await;

    let rows = srv
        .query_rows("SELECT abs('-5'), abs('-1.50'), round(1.234, '2')")
        .await
        .expect("untyped numeric literals must coerce");
    assert_eq!(
        rows,
        vec![vec![
            "5".to_string(),
            "1.50".to_string(),
            "1.23".to_string()
        ]]
    );

    assert_eq!(sql_error_code(&srv, "SELECT abs('abc')").await, "22P02");
    assert_eq!(sql_error_code(&srv, "SELECT abs(true)").await, "42883");

    let null_rows = srv
        .query_rows("SELECT upper(NULL), abs(NULL), is_nanoid(NULL), st_x(NULL)")
        .await
        .expect("NULL arguments propagate");
    assert_eq!(
        null_rows,
        vec![vec![
            String::new(),
            String::new(),
            String::new(),
            String::new()
        ]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_dynamic_rows_decide_at_runtime() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION dyn_docs (id TEXT PRIMARY KEY) WITH (engine='document_schemaless')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO dyn_docs { id: '1', v: 10 }")
        .await
        .unwrap();
    srv.exec("INSERT INTO dyn_docs { id: '2', v: 'bad' }")
        .await
        .unwrap();

    let ok_rows = srv
        .query_text("SELECT abs(v) FROM dyn_docs WHERE id = '1'")
        .await
        .expect("numeric dynamic field must succeed");
    assert_eq!(ok_rows, vec!["10".to_string()]);

    let code = sql_error_code(&srv, "SELECT abs(v) FROM dyn_docs WHERE id = '2'").await;
    assert_eq!(code, "22000");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_type_errors_on_extended_http_and_ndjson() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION f_routes (id INT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO f_routes (id, g) VALUES (1, 'a')")
        .await
        .unwrap();

    // Extended protocol with typed parameter binding.
    let ext_err = srv
        .client
        .query("SELECT upper($1::int), is_nanoid($1::int)", &[&1i32])
        .await
        .expect_err("extended query with wrong param type must error");
    assert!(ext_err.as_db_error().is_some(), "{ext_err}");

    // HTTP POST /v1/query.
    let http = reqwest::Client::new();
    let http_resp = http
        .post(format!("http://127.0.0.1:{}/v1/query", srv.http_port))
        .json(&serde_json::json!({ "sql": "SELECT upper(id), is_nanoid(id) FROM f_routes WHERE id = 1" }))
        .send()
        .await
        .expect("POST /v1/query");
    let http_status = http_resp.status();
    let http_body = http_resp.text().await.expect("http body");
    assert!(
        !http_status.is_success() || http_body.contains("\"error\""),
        "/v1/query must reject wrong-type call: {http_status} {http_body}"
    );

    // NDJSON POST /v1/query/stream.
    let ndjson_resp = http
        .post(format!(
            "http://127.0.0.1:{}/v1/query/stream",
            srv.http_port
        ))
        .json(&serde_json::json!({ "sql": "SELECT upper(id), is_nanoid(id) FROM f_routes WHERE id = 1" }))
        .send()
        .await
        .expect("POST /v1/query/stream");
    let ndjson_status = ndjson_resp.status();
    let ndjson_body = ndjson_resp.text().await.expect("ndjson body");
    assert!(
        !ndjson_status.is_success() || ndjson_body.contains("\"error\""),
        "/v1/query/stream must reject wrong-type call: {ndjson_status} {ndjson_body}"
    );
}
