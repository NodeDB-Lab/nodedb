// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for:
//! - `#799`: SQL comments in `SET`, `SHOW`, and `RESET`.
//! - `#796`: JSON string escapes and braces in `GRAPH ALGO PERSONALIZATION`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_commands_strip_comments_and_preserve_literals() {
    let srv = TestServer::start().await;

    // Leading, inline, nested, and trailing comments on SHOW.
    let rows = srv
        .query_rows("/* c */ SHOW search_path;")
        .await
        .expect("leading block comment SHOW");
    assert_eq!(rows.len(), 1);

    let rows = srv
        .query_rows("/* outer /* inner */ still */ SHOW /* mid */ search_path -- tail")
        .await
        .expect("nested block comment SHOW");
    assert_eq!(rows.len(), 1);

    // Comments on SET and preservation of comment markers inside quoted values.
    srv.exec("-- lead\nSET application_name /* mid */ = /* val */ 'a /* b */ -- c' -- tail")
        .await
        .expect("SET with comments and literal comment text");
    let rows = srv
        .query_rows("SHOW application_name")
        .await
        .expect("SHOW application_name");
    assert_eq!(rows, vec![vec!["a /* b */ -- c".to_string()]]);

    // Comments adjacent to keywords/tokens must not merge them.
    srv.exec("SET/*c*/search_path/*c*/TO/*c*/public")
        .await
        .expect("SET with tight comments");

    // Comments on RESET.
    srv.exec("/* c */ RESET /* mid */ application_name /* tail */")
        .await
        .expect("RESET with comments");
    let rows = srv
        .query_rows("SHOW application_name")
        .await
        .expect("SHOW application_name after reset");
    assert_eq!(rows, vec![vec![String::new()]]);

    // Unterminated block comment returns syntax error.
    let err = srv
        .query_rows("/* unterminated SHOW search_path")
        .await
        .expect_err("unterminated block comment must fail");
    let msg = err.to_string();
    assert!(
        msg.contains("unterminated") || msg.contains("42601"),
        "unexpected error: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graph_algo_personalization_accepts_json_braces_and_apostrophes() {
    let srv = TestServer::start().await;

    for sql in [
        "CREATE COLLECTION ga_nodes (id STRING PRIMARY KEY) WITH (engine='document_schemaless')",
        "INSERT INTO ga_nodes (id) VALUES ('a}b')",
        "INSERT INTO ga_nodes (id) VALUES ('a{b')",
        "INSERT INTO ga_nodes (id) VALUES ('o''neil')",
        "GRAPH INSERT EDGE IN 'ga_nodes' FROM 'a}b' TO 'a{b' TYPE 'LINK'",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    for sql in [
        r#"GRAPH ALGO PAGERANK ON 'ga_nodes' PERSONALIZATION {"a}b": 1.0}"#,
        r#"GRAPH ALGO PAGERANK ON 'ga_nodes' PERSONALIZATION {"a{b": 1.0} ITERATIONS 5"#,
        r#"GRAPH ALGO PAGERANK ON 'ga_nodes' PERSONALIZATION {"o'neil": 1.0} ITERATIONS 5"#,
    ] {
        let rows = srv
            .query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(!rows.is_empty(), "{sql}: expected rows");
    }
}
