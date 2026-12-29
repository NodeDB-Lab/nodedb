// SPDX-License-Identifier: BUSL-1.1

//! Out-of-range calendar DATE literals return SQLSTATE 22008, and malformed
//! ::json / ::jsonb casts return SQLSTATE 22P02 on both constant and column
//! evaluation paths.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_date_literal_and_malformed_json_casts_return_pg_sqlstates() {
    let server = TestServer::start().await;

    // Out-of-range calendar dates answer 22008.
    server
        .expect_error("SELECT DATE '2024-02-30'", "SQLSTATE 22008")
        .await;
    server
        .expect_error("SELECT DATE '2023-02-29'", "SQLSTATE 22008")
        .await;
    server
        .expect_error("SELECT '2024-02-30'::date", "SQLSTATE 22008")
        .await;
    // Valid leap-day DATE literal succeeds.
    let valid_date = server
        .query_text("SELECT DATE '2024-02-29'")
        .await
        .expect("valid leap-day DATE literal");
    assert_eq!(valid_date, ["2024-02-29"]);

    // Malformed constant ::json and ::jsonb casts answer 22P02.
    server
        .expect_error("SELECT '{\"a\": 1'::json", "SQLSTATE 22P02")
        .await;
    server
        .expect_error("SELECT '{\"a\": 1'::jsonb", "SQLSTATE 22P02")
        .await;
    // Valid ::json and ::jsonb casts succeed.
    let valid_json = server
        .query_text("SELECT '{\"a\": 1}'::jsonb")
        .await
        .expect("valid jsonb cast");
    assert_eq!(valid_json, ["{\"a\": 1}"]);

    // Runtime column ::json and ::jsonb casts on malformed text answer 22P02.
    server
        .exec(
            "CREATE COLLECTION jc_rows (id TEXT PRIMARY KEY, raw TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create jc_rows");
    server
        .exec("INSERT INTO jc_rows (id, raw) VALUES ('bad', '{\"a\": 1'), ('ok', '{\"a\": 1}')")
        .await
        .expect("insert jc_rows");
    server
        .expect_error(
            "SELECT raw::json FROM jc_rows WHERE id = 'bad'",
            "SQLSTATE 22P02",
        )
        .await;
    server
        .expect_error(
            "SELECT raw::jsonb FROM jc_rows WHERE id = 'bad'",
            "SQLSTATE 22P02",
        )
        .await;
    let ok_col = server
        .query_text("SELECT raw::jsonb FROM jc_rows WHERE id = 'ok'")
        .await
        .expect("valid runtime jsonb cast");
    assert_eq!(ok_col, ["{\"a\": 1}"]);
}
