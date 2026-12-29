// SPDX-License-Identifier: BUSL-1.1

//! Round 3 regression coverage for `#734`, `#735`, `#737`, `#741`, `#742`,
//! and `#768`.

use crate::harness::TestServer;

#[tokio::test]
async fn alter_add_column_preserves_quoted_case_and_spaces() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "columnar", "kv"] {
        let coll = format!("q_{engine}");
        server
            .client
            .simple_query(&format!(
                "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY) WITH (engine='{engine}')"
            ))
            .await
            .expect("create");
        server
            .client
            .simple_query(&format!(
                "ALTER COLLECTION {coll} ADD COLUMN \"MixedCol\" TEXT"
            ))
            .await
            .expect("add MixedCol");
        server
            .client
            .simple_query(&format!(
                "ALTER COLLECTION {coll} ADD COLUMN \"Second Col\" TEXT"
            ))
            .await
            .expect("add Second Col");
        server
            .client
            .simple_query(&format!(
                "INSERT INTO {coll} (id, \"MixedCol\", \"Second Col\") VALUES ('1', 'a', 'b')"
            ))
            .await
            .expect("insert quoted cols");
        let rows = server
            .query_text_joined(&format!(
                "SELECT \"MixedCol\", \"Second Col\" FROM {coll} WHERE id = '1'"
            ))
            .await
            .expect("select quoted cols");
        assert_eq!(rows, vec!["a\tb"]);
    }
}

#[tokio::test]
async fn kv_add_column_appears_in_catalog_introspection() {
    let server = TestServer::start().await;
    server
        .client
        .simple_query("CREATE COLLECTION k (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='kv')")
        .await
        .expect("create kv");
    server
        .client
        .simple_query("ALTER COLLECTION k ADD COLUMN extra TEXT")
        .await
        .expect("add column");

    let desc = server.query_text("DESCRIBE k").await.expect("describe k");
    assert!(
        desc.iter().any(|r| r.contains("extra")),
        "describe: {desc:?}"
    );

    let info = server
        .query_text("SELECT column_name FROM information_schema.columns WHERE table_name = 'k'")
        .await
        .expect("information_schema.columns");
    assert!(info.iter().any(|r| r == "extra"), "info_schema: {info:?}");

    let pg_attr = server
        .query_text(
            "SELECT attname FROM pg_catalog.pg_attribute a \
             JOIN pg_catalog.pg_class c ON a.attrelid = c.oid \
             WHERE c.relname = 'k'",
        )
        .await
        .expect("pg_attribute");
    assert!(
        pg_attr.iter().any(|r| r == "extra"),
        "pg_attribute: {pg_attr:?}"
    );
}

#[tokio::test]
async fn create_function_single_quoted_body_and_return_type_check() {
    let server = TestServer::start().await;
    server
        .client
        .simple_query("CREATE FUNCTION f1(x BIGINT) RETURNS BIGINT AS 'SELECT x + 1'")
        .await
        .expect("single-quoted SQL body");
    let rows = server.query_text("SELECT f1(1)").await.expect("call f1");
    assert_eq!(rows, vec!["2"]);

    server
        .client
        .simple_query(
            "CREATE FUNCTION f6(x BIGINT) RETURNS BIGINT AS $$SELECT x + 1$$ LANGUAGE SQL",
        )
        .await
        .expect("trailing LANGUAGE SQL");
    let rows = server.query_text("SELECT f6(2)").await.expect("call f6");
    assert_eq!(rows, vec!["3"]);

    let err = server
        .client
        .simple_query("CREATE FUNCTION bad_type(x BIGINT) RETURNS BIGINT AS SELECT 'abc'")
        .await
        .expect_err("text literal for RETURNS BIGINT must fail");
    assert_eq!(err.as_db_error().expect("db error").code().code(), "42804");

    let err = server
        .client
        .simple_query("CREATE FUNCTION bad_sql(x BIGINT) RETURNS BIGINT AS 'not sql at all'")
        .await
        .expect_err("invalid SQL body must fail");
    assert_eq!(err.as_db_error().expect("db error").code().code(), "42601");
}

#[tokio::test]
async fn drop_index_handles_quoted_and_spaced_names() {
    let server = TestServer::start().await;
    server
        .client
        .simple_query(
            "CREATE COLLECTION t (id TEXT PRIMARY KEY, a TEXT, b TEXT) WITH (engine='document_strict')",
        )
        .await
        .expect("create t");
    for create_sql in [
        "CREATE INDEX \"t_a\" ON t (a)",
        "CREATE INDEX \"Mixed\" ON t (a)",
        "CREATE INDEX \"with space\" ON t (a)",
        "CREATE UNIQUE INDEX \"u_b\" ON t (b)",
    ] {
        server
            .client
            .simple_query(create_sql)
            .await
            .expect(create_sql);
    }
    for drop_sql in [
        "DROP INDEX IF EXISTS \"t_a\"",
        "DROP INDEX \"Mixed\"",
        "DROP INDEX \"with space\"",
        "DROP INDEX \"u_b\"",
    ] {
        server.client.simple_query(drop_sql).await.expect(drop_sql);
    }
    let remaining = server
        .query_text("SHOW INDEXES ON t")
        .await
        .expect("show indexes");
    for name in ["t_a", "Mixed", "with space", "u_b"] {
        assert!(
            remaining.iter().all(|row| !row.contains(name)),
            "index {name} should be dropped: {remaining:?}"
        );
    }
}

#[tokio::test]
async fn drop_consumer_group_if_exists_drops_existing_group() {
    let server = TestServer::start().await;
    server
        .client
        .simple_query(
            "CREATE COLLECTION cg_t (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        )
        .await
        .expect("create coll");
    server
        .client
        .simple_query("CREATE CHANGE STREAM cg_s ON cg_t")
        .await
        .expect("create stream");
    server
        .client
        .simple_query("CREATE CONSUMER GROUP g ON cg_s")
        .await
        .expect("create group");
    server
        .client
        .simple_query("DROP CONSUMER GROUP IF EXISTS missing ON cg_s")
        .await
        .expect("drop missing if exists");
    server
        .client
        .simple_query("DROP CONSUMER GROUP IF EXISTS g ON cg_s")
        .await
        .expect("drop existing if exists");
    let groups = server
        .query_text("SHOW CONSUMER GROUPS ON cg_s")
        .await
        .expect("show groups");
    assert!(
        groups.iter().all(|row| !row.contains('g')),
        "group g should be dropped: {groups:?}"
    );
}

#[tokio::test]
async fn default_tenant_zero_quota_can_be_read_and_altered() {
    let server = TestServer::start().await;
    server
        .client
        .simple_query("ALTER TENANT 0 SET QUOTA max_qps = 20000")
        .await
        .expect("alter tenant 0");
    server
        .client
        .simple_query("ALTER TENANT 0 IN DATABASE default SET QUOTA (max_qps = 25000)")
        .await
        .expect("alter tenant 0 in db");
    let quota = server
        .query_text("SHOW TENANT QUOTA FOR 0 IN DATABASE default")
        .await
        .expect("show tenant 0 quota");
    assert!(!quota.is_empty(), "quota row expected");
    let err = server
        .client
        .simple_query("DROP TENANT 0")
        .await
        .expect_err("DROP TENANT 0 must be refused");
    assert!(err.as_db_error().is_some());
}
