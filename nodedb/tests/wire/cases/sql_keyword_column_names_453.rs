// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire regression tests for GitHub issue #453:
//! Columns named `version`, `user`, `current_date`, or `current_schema` must
//! resolve to columns when unquoted (`version`, or non-reserved `current_schema`
//! when declared in scope), quoted (`"version"`, `"user"`, `"current_date"`,
//! `"current_schema"`), or table-qualified (`t.version`, `t."user"`,
//! `t.current_date`, `t.current_schema`), while `SELECT version()` and
//! standalone SQL zero-arg keyword functions continue to work.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_version_column_and_update_and_version_function() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION u6 (id TEXT PRIMARY KEY, version INT) WITH (engine='document_strict')",
    )
    .await
    .expect("CREATE COLLECTION u6");
    srv.exec("INSERT INTO u6 (id, version) VALUES ('a', 7)")
        .await
        .expect("INSERT into u6");

    assert_eq!(
        srv.query_text("SELECT version FROM u6").await.unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text(r#"SELECT "version" FROM u6"#).await.unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text("SELECT u6.version FROM u6").await.unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text(r#"SELECT u6."version" FROM u6"#)
            .await
            .unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text("SELECT id FROM u6 WHERE version = 7")
            .await
            .unwrap(),
        vec!["a"]
    );
    assert_eq!(
        srv.query_text(r#"SELECT id FROM u6 WHERE "version" = 7"#)
            .await
            .unwrap(),
        vec!["a"]
    );
    assert_eq!(
        srv.query_text("SELECT id FROM u6 WHERE u6.version = 7")
            .await
            .unwrap(),
        vec!["a"]
    );

    srv.exec("UPDATE u6 SET version = version + 1 WHERE id = 'a'")
        .await
        .expect("UPDATE u6 version = version + 1");
    assert_eq!(
        srv.query_text("SELECT version FROM u6").await.unwrap(),
        vec!["8"]
    );

    let version_fn = srv
        .query_text("SELECT version()")
        .await
        .expect("SELECT version() must still succeed");
    assert_eq!(version_fn.len(), 1);
    assert!(
        version_fn[0].starts_with("PostgreSQL "),
        "SELECT version() should return server version string, got: {:?}",
        version_fn[0]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_quoted_and_qualified_keyword_columns() {
    let srv = TestServer::start().await;
    srv.exec(
        r#"CREATE COLLECTION u7 (id TEXT PRIMARY KEY, "user" TEXT, current_date TEXT, current_schema TEXT) WITH (engine='document_strict')"#,
    )
    .await
    .expect("CREATE COLLECTION u7");
    srv.exec(
        r#"INSERT INTO u7 (id, "user", current_date, current_schema) VALUES ('a', 'u', 'd', 's')"#,
    )
    .await
    .expect("INSERT into u7");

    assert_eq!(
        srv.query_text(r#"SELECT "user" FROM u7"#).await.unwrap(),
        vec!["u"]
    );
    assert_eq!(
        srv.query_text(r#"SELECT "current_date" FROM u7"#)
            .await
            .unwrap(),
        vec!["d"]
    );
    assert_eq!(
        srv.query_text("SELECT current_schema FROM u7")
            .await
            .unwrap(),
        vec!["s"]
    );
    assert_eq!(
        srv.query_text(r#"SELECT "current_schema" FROM u7"#)
            .await
            .unwrap(),
        vec!["s"]
    );
    assert_eq!(
        srv.query_rows(r#"SELECT u7."user", u7.current_date, u7.current_schema FROM u7"#)
            .await
            .unwrap(),
        vec![vec!["u".to_string(), "d".to_string(), "s".to_string()]]
    );
    assert_eq!(
        srv.query_text(
            r#"SELECT id FROM u7 WHERE u7."user" = 'u' AND u7.current_date = 'd' AND current_schema = 's'"#,
        )
        .await
        .unwrap(),
        vec!["a"]
    );

    // Explicit parens still invoke the catalog function even when column exists.
    assert_eq!(
        srv.query_text("SELECT current_schema() FROM u7")
            .await
            .unwrap(),
        vec!["public"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schemaless_version_and_qualified_keyword_columns() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION u8").await.expect("CREATE u8");
    srv.exec("INSERT INTO u8 (id, version) VALUES ('a', 7)")
        .await
        .expect("INSERT u8 version");

    assert_eq!(
        srv.query_text("SELECT version FROM u8").await.unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text(r#"SELECT "version" FROM u8"#).await.unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text("SELECT u8.version FROM u8").await.unwrap(),
        vec!["7"]
    );
    assert_eq!(
        srv.query_text("SELECT id FROM u8 WHERE version = 7")
            .await
            .unwrap(),
        vec!["a"]
    );

    srv.exec(
        r#"INSERT INTO u8 (id, "user", current_date, current_schema) VALUES ('b', 'u2', 'd2', 's2')"#,
    )
    .await
    .expect("INSERT u8 keyword columns");
    assert_eq!(
        srv.query_rows(
            r#"SELECT "user", "current_date", "current_schema" FROM u8 WHERE id = 'b'"#,
        )
        .await
        .unwrap(),
        vec![vec!["u2".to_string(), "d2".to_string(), "s2".to_string()]]
    );
    assert_eq!(
        srv.query_rows(
            r#"SELECT u8."user", u8.current_date, u8.current_schema FROM u8 WHERE id = 'b'"#,
        )
        .await
        .unwrap(),
        vec![vec!["u2".to_string(), "d2".to_string(), "s2".to_string()]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_zero_arg_keyword_functions_continue_to_work() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION plain_tbl (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("CREATE plain_tbl");
    srv.exec("INSERT INTO plain_tbl (id) VALUES ('x')")
        .await
        .expect("INSERT plain_tbl");

    let ts = srv
        .query_text("SELECT current_timestamp")
        .await
        .expect("SELECT current_timestamp");
    assert!(!ts.is_empty() && !ts[0].is_empty());

    let date = srv
        .query_text("SELECT current_date")
        .await
        .expect("SELECT current_date");
    assert_eq!(date.len(), 1);
    assert_eq!(date[0].len(), 10, "expected YYYY-MM-DD, got {:?}", date[0]);

    let cur_user = srv
        .query_text("SELECT current_user")
        .await
        .expect("SELECT current_user");
    assert_eq!(cur_user, vec!["nodedb"]);

    let bare_user = srv.query_text("SELECT user").await.expect("SELECT user");
    assert_eq!(bare_user, vec!["nodedb"]);

    let schema = srv
        .query_text("SELECT current_schema")
        .await
        .expect("SELECT current_schema");
    assert_eq!(schema, vec!["public"]);

    let schema_over_table = srv
        .query_text("SELECT current_schema FROM plain_tbl")
        .await
        .expect("SELECT current_schema from table without conflicting column");
    assert_eq!(schema_over_table, vec!["public"]);

    // Qualified keyword column on a strict table lacking that column must fail
    // as undefined column (42703), never fall back to the keyword function.
    srv.expect_error("SELECT plain_tbl.current_date FROM plain_tbl", "42703")
        .await;
}
