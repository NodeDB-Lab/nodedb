// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for built-in function argument type checking, untyped literal
//! coercion, NULL propagation, window functions, nested typed functions, and
//! schemaless dynamic row handling.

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
    srv.exec(
        "CREATE COLLECTION f_empty (id INT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_type_arguments_error_across_engines_and_families() {
    let srv = TestServer::start().await;
    seed_typed_engines(&srv).await;

    let plan_42883_exprs = [
        "upper(id)",
        "abs(g)",
        "is_nanoid(id)",
        "uuid_version(id)",
        "id_type(id)",
        "array_length(id)",
        "array_contains(id, 'a')",
        "json_exists(g, id)",
        "pg_to_tsvector('english', id)",
        "st_geohash(g, g, 6)",
        "st_x(id)",
        "sum(g)",
        "avg(g)",
        "sum(g) OVER ()",
        "avg(g) OVER ()",
        "abs(ulid())",
        "abs(st_point(1, 2))",
        "upper(make_array(1, 2))",
        "abs(to_jsonb(1))",
        "nullif(upper(g), id)",
    ];

    let runtime_22000_exprs = [
        "extract('year', id)",
        "time_bucket(id, 300)",
        "json_extract(id, '$.a')",
        "json_merge(id, g)",
    ];

    let invalid_literal_22p02_exprs = [
        "round(id, 'bad')",
        "substr(g, 'bad', 1)",
        "ntile('bad') OVER ()",
        "nullif(length(g), 'bad')",
    ];

    for tbl in ["f_strict", "f_schemaless", "f_columnar", "f_kv"] {
        let expected_wrong_type = if tbl == "f_schemaless" {
            "22000"
        } else {
            "42883"
        };
        for expr in plan_42883_exprs {
            if tbl == "f_schemaless" && expr == "nullif(upper(g), id)" {
                continue;
            }
            let sql = format!("SELECT {expr} FROM {tbl}");
            let got = sql_error_code(&srv, &sql).await;
            if tbl == "f_schemaless" {
                assert!(
                    got == "22000" || got == "42883",
                    "{sql}: expected 22000 or 42883 on open_schema, got {got}"
                );
            } else {
                assert_eq!(got, expected_wrong_type, "{sql}");
            }
        }

        for expr in runtime_22000_exprs {
            let sql = format!("SELECT {expr} FROM {tbl} WHERE id = 1");
            assert_eq!(sql_error_code(&srv, &sql).await, "22000", "{sql}");
        }

        for expr in invalid_literal_22p02_exprs {
            let sql = format!("SELECT {expr} FROM {tbl}");
            assert_eq!(sql_error_code(&srv, &sql).await, "22P02", "{sql}");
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

    // A 0-row strict table proves these rejections happen at plan time rather
    // than during row evaluation.
    for expr in plan_42883_exprs {
        let sql = format!("SELECT {expr} FROM f_empty");
        assert_eq!(sql_error_code(&srv, &sql).await, "42883", "{sql}");
    }
    for expr in invalid_literal_22p02_exprs {
        let sql = format!("SELECT {expr} FROM f_empty");
        assert_eq!(sql_error_code(&srv, &sql).await, "22P02", "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn untyped_literals_coerce_and_null_propagates() {
    let srv = TestServer::start().await;

    let rows = srv
        .query_rows("SELECT abs('-5'), abs(' 5 '), abs('-1.50'), round(1.234, '2')")
        .await
        .expect("untyped numeric literals must coerce");
    assert_eq!(
        rows,
        vec![vec![
            "5".to_string(),
            "5".to_string(),
            "1.50".to_string(),
            "1.23".to_string(),
        ]]
    );

    assert_eq!(sql_error_code(&srv, "SELECT abs('abc')").await, "22P02");
    assert_eq!(sql_error_code(&srv, "SELECT abs('   ')").await, "22P02");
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
            String::new(),
        ]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn window_and_nested_typed_functions_validate_and_coerce() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION f_win (id INT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO f_win (id, g) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await
        .unwrap();

    let lag_one = srv
        .query_text("SELECT lag(id, '1') OVER (ORDER BY id) FROM f_win ORDER BY id")
        .await
        .expect("lag(id, '1') coerces offset");
    assert_eq!(
        lag_one,
        vec![String::new(), "1".to_string(), "2".to_string()]
    );

    let lag_two = srv
        .query_text("SELECT lag(id, '2') OVER (ORDER BY id) FROM f_win ORDER BY id")
        .await
        .expect("lag(id, '2') coerces offset to 2");
    assert_eq!(lag_two, vec![String::new(), String::new(), "1".to_string()]);

    let ntile_rows = srv
        .query_text("SELECT ntile('2') OVER (ORDER BY id) FROM f_win ORDER BY id")
        .await
        .expect("ntile('2') coerces bucket count");
    assert_eq!(
        ntile_rows,
        vec!["1".to_string(), "1".to_string(), "2".to_string()]
    );

    assert_eq!(
        sql_error_code(&srv, "SELECT sum(g) OVER () FROM f_win").await,
        "42883"
    );
    assert_eq!(
        sql_error_code(&srv, "SELECT ntile('bad') OVER () FROM f_win").await,
        "22P02"
    );

    for bad_fromless in [
        "SELECT abs(ulid())",
        "SELECT abs(st_point(1, 2))",
        "SELECT upper(make_array(1, 2))",
        "SELECT abs(to_jsonb(1))",
        "SELECT nullif(ulid(), 5)",
        "SELECT nullif(st_point(1, 2), 5)",
        "SELECT nullif(make_array(1, 2), 5)",
        "SELECT nullif(to_jsonb(1), 5)",
    ] {
        assert_eq!(
            sql_error_code(&srv, bad_fromless).await,
            "42883",
            "{bad_fromless}"
        );
    }

    assert_eq!(
        sql_error_code(&srv, "SELECT nullif(make_array(1, 2), 'bad')").await,
        "22P02"
    );

    let nested_ok = srv
        .query_rows("SELECT st_x(st_point(1, 2)), array_length(make_array(1, 2)), is_ulid(ulid())")
        .await
        .expect("valid nested typed calls must succeed");
    assert_eq!(nested_ok.len(), 1);
    let x: f64 = nested_ok[0][0].parse().expect("numeric st_x");
    assert!((x - 1.0).abs() < 1e-9);
    assert_eq!(nested_ok[0][1], "2");
    assert_eq!(nested_ok[0][2], "t");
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
