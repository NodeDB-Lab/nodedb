// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for permission-tree source validation, dependency guards on
//! `DROP` / `CONVERT`, and database-qualified `EXPLAIN PERMISSION`.

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

async fn query_sqlstate(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Result<Vec<Vec<String>>, (String, String)> {
    match client.simple_query(sql).await {
        Ok(msgs) => Ok(msgs
            .into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("").to_string())
                        .collect(),
                ),
                _ => None,
            })
            .collect()),
        Err(e) => Err(e.as_db_error().map_or_else(
            || (String::new(), e.to_string()),
            |db| (db.code().code().to_string(), db.message().to_string()),
        )),
    }
}

async fn assert_sqlstate(server: &TestServer, sql: &str, expected_code: &str, context: &str) {
    match query_sqlstate(&server.client, sql).await {
        Ok(rows) => panic!("{context}: expected SQLSTATE {expected_code}, got success: {rows:?}"),
        Err((code, msg)) => assert_eq!(
            code, expected_code,
            "{context}: expected SQLSTATE {expected_code}, got {code}: {msg}"
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_permission_tree_refuses_non_document_and_missing_sources() {
    let server = TestServer::start().await;

    for sql in [
        "CREATE COLLECTION pts_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "CREATE COLLECTION pts_col (id TEXT, parent_id TEXT) WITH (engine='columnar')",
        "CREATE COLLECTION pts_doc_strict (id TEXT PRIMARY KEY, parent_id TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION pts_doc_schemaless",
        "CREATE COLLECTION pts_grants",
        "CREATE COLLECTION pts_grants_strict (resource_id TEXT PRIMARY KEY, grantee TEXT, \
         level TEXT, inherited BOOL) WITH (engine='document_strict')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Non-document governed collections must be refused (0A000).
    for governed in ["pts_kv", "pts_col"] {
        assert_sqlstate(
            &server,
            &format!(
                "ALTER COLLECTION {governed} SET PERMISSION_TREE = '{{\
                    \"resource_column\":\"id\",\
                    \"graph_index\":\"pts_g\",\
                    \"permission_table\":\"pts_grants\"\
                }}'"
            ),
            "0A000",
            &format!("governed collection {governed}"),
        )
        .await;
    }

    // Non-document permission tables must be refused (0A000).
    for perm_table in ["pts_kv", "pts_col"] {
        assert_sqlstate(
            &server,
            &format!(
                "ALTER COLLECTION pts_doc_strict SET PERMISSION_TREE = '{{\
                    \"resource_column\":\"id\",\
                    \"graph_index\":\"pts_g\",\
                    \"permission_table\":\"{perm_table}\"\
                }}'"
            ),
            "0A000",
            &format!("permission table {perm_table}"),
        )
        .await;
    }

    // Missing permission table must be refused (42P01).
    assert_sqlstate(
        &server,
        "ALTER COLLECTION pts_doc_strict SET PERMISSION_TREE = '{\
            \"resource_column\":\"id\",\
            \"graph_index\":\"pts_g\",\
            \"permission_table\":\"pts_missing\"\
        }'",
        "42P01",
        "missing permission table",
    )
    .await;

    // Document strict + schemaless combinations succeed.
    server
        .exec(
            "ALTER COLLECTION pts_doc_strict SET PERMISSION_TREE = '{\
                \"resource_column\":\"id\",\
                \"graph_index\":\"pts_g1\",\
                \"permission_table\":\"pts_grants\"\
            }'",
        )
        .await
        .expect("strict governed + schemaless grants must succeed");
    server
        .exec(
            "ALTER COLLECTION pts_doc_schemaless SET PERMISSION_TREE = '{\
                \"resource_column\":\"id\",\
                \"graph_index\":\"pts_g2\",\
                \"permission_table\":\"pts_grants_strict\"\
            }'",
        )
        .await
        .expect("schemaless governed + strict grants must succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_and_convert_refused_for_active_permission_tree_sources() {
    let server = TestServer::start().await;

    for sql in [
        "CREATE COLLECTION ptd_docs (id TEXT PRIMARY KEY, parent_id TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION ptd_grants",
        "ALTER COLLECTION ptd_docs SET PERMISSION_TREE = '{\
            \"resource_column\":\"id\",\
            \"graph_index\":\"ptd_idx\",\
            \"permission_table\":\"ptd_grants\"\
        }'",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Both DROP variants and CONVERT must refuse both the governed collection and
    // its permission table while the tree is active (2BP01).
    for (sql, ctx) in [
        ("DROP COLLECTION ptd_docs", "DROP governed collection"),
        (
            "DROP COLLECTION ptd_docs PURGE",
            "DROP PURGE governed collection",
        ),
        ("DROP COLLECTION ptd_grants", "DROP permission table"),
        (
            "DROP COLLECTION ptd_grants PURGE",
            "DROP PURGE permission table",
        ),
        (
            "CONVERT COLLECTION ptd_docs TO document_schemaless",
            "CONVERT governed collection",
        ),
        (
            "CONVERT COLLECTION ptd_docs TO kv (id TEXT PRIMARY KEY, parent_id TEXT)",
            "CONVERT governed collection to kv",
        ),
        (
            "CONVERT COLLECTION ptd_grants TO kv (key TEXT PRIMARY KEY, value TEXT)",
            "CONVERT permission table to kv",
        ),
    ] {
        assert_sqlstate(&server, sql, "2BP01", ctx).await;
    }

    // After DROP PERMISSION_TREE, conversion and drops are permitted again.
    server
        .exec("ALTER COLLECTION ptd_docs DROP PERMISSION_TREE")
        .await
        .expect("drop permission tree");
    server
        .exec("CONVERT COLLECTION ptd_docs TO document_schemaless")
        .await
        .expect("convert governed collection after drop permission tree");
    server
        .exec("DROP COLLECTION ptd_docs")
        .await
        .expect("drop governed collection after drop permission tree");
    server
        .exec("DROP COLLECTION ptd_grants")
        .await
        .expect("drop permission table after drop permission tree");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_permission_resolves_database_qualified_rls_policies() {
    let (server, db) = TestServer::with_database("exp_perm_db").await;
    let pw = test_secret("exp_user");

    for sql in [
        "CREATE COLLECTION exp_orders (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
        "CREATE RLS POLICY exp_orders_read ON exp_orders FOR READ USING (owner = $auth.username)",
        "USE DATABASE default",
        "CREATE COLLECTION exp_orders (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server.create_user("exp_user", &pw, "readwrite").await;
    server
        .exec(&format!("GRANT ALL ON DATABASE {db} TO exp_user"))
        .await
        .expect("grant db");

    server
        .exec(&format!("USE DATABASE {db}"))
        .await
        .expect("switch to named db");
    let rows_named = server
        .query_named_rows("EXPLAIN PERMISSION READ ON exp_orders FOR AUTH USER 'exp_user'")
        .await
        .expect("EXPLAIN PERMISSION in named db");
    let rls_named = rows_named
        .iter()
        .find(|r| r.get("check").map(String::as_str) == Some("rls_policies"))
        .expect("rls_policies step in named db");
    assert_eq!(
        rls_named.get("result").map(String::as_str),
        Some("1 policies"),
        "named db must find db-qualified RLS policy: {rls_named:?}"
    );
    assert_eq!(
        rls_named.get("source").map(String::as_str),
        Some("exp_orders_read")
    );

    server
        .exec("USE DATABASE default")
        .await
        .expect("switch back to default db");
    let rows_default = server
        .query_named_rows("EXPLAIN PERMISSION READ ON exp_orders FOR AUTH USER 'exp_user'")
        .await
        .expect("EXPLAIN PERMISSION in default db");
    let rls_default = rows_default
        .iter()
        .find(|r| r.get("check").map(String::as_str) == Some("rls_policies"))
        .expect("rls_policies step in default db");
    assert_eq!(
        rls_default.get("result").map(String::as_str),
        Some("0 policies"),
        "default db must not observe named db policy: {rls_default:?}"
    );
}
