// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `DROP ROLE` and `DROP USER` revoke all grants held by
//! the dropped grantee so recreating the same role or username never inherits
//! prior privileges.

use crate::harness::TestServer;

fn test_credential(label: &str) -> String {
    format!("{label}-{}-k9", std::process::id())
}

async fn err_sqlstate(client: &tokio_postgres::Client, sql: &str) -> String {
    let Err(err) = client.simple_query(sql).await else {
        panic!("expected SQL error for: {sql}");
    };
    err.as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| panic!("expected DbError SQLSTATE for '{sql}', got: {err:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_role_revokes_grants_before_role_name_reuse() {
    let server = TestServer::start().await;
    let password = test_credential("dgp_role_user");

    server
        .exec("CREATE COLLECTION dgp_role_docs (id TEXT PRIMARY KEY, body TEXT NOT NULL) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    server
        .exec("CREATE ROLE dgp_writer")
        .await
        .expect("create role");
    server
        .exec("GRANT WRITE ON dgp_role_docs TO dgp_writer")
        .await
        .expect("grant write to role");

    let before_drop = server
        .query_rows("SHOW PERMISSIONS FOR dgp_writer")
        .await
        .expect("show permissions before drop");
    assert_eq!(before_drop.len(), 1);

    server
        .exec("DROP ROLE dgp_writer")
        .await
        .expect("drop role");

    let after_drop = server
        .query_rows("SHOW PERMISSIONS FOR dgp_writer")
        .await
        .expect("show permissions after drop");
    assert!(
        after_drop.is_empty(),
        "expected 0 permission rows after DROP ROLE, got: {after_drop:?}"
    );

    server
        .exec("CREATE ROLE dgp_writer")
        .await
        .expect("recreate role with same name");

    let after_recreate = server
        .query_rows("SHOW PERMISSIONS FOR dgp_writer")
        .await
        .expect("show permissions after role recreation");
    assert!(
        after_recreate.is_empty(),
        "expected 0 permission rows after recreating role, got: {after_recreate:?}"
    );

    server
        .exec(&format!(
            "CREATE USER dgp_role_holder WITH PASSWORD '{password}' ROLE dgp_writer"
        ))
        .await
        .expect("create user holding recreated role");

    let (client, handle) = server
        .connect_as("dgp_role_holder", &password)
        .await
        .expect("connect as dgp_role_holder");

    let code = err_sqlstate(
        &client,
        "INSERT INTO dgp_role_docs (id, body) VALUES ('r1', 'denied')",
    )
    .await;
    assert_eq!(code, "42501");

    drop(client);
    handle.abort();

    let rows = server
        .query_text("SELECT id FROM dgp_role_docs")
        .await
        .expect("query collection");
    assert!(rows.is_empty(), "denied insert must not persist: {rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_user_revokes_grants_before_username_reuse() {
    let server = TestServer::start().await;
    let password = test_credential("dgp_user");

    server
        .exec("CREATE COLLECTION dgp_user_docs (id TEXT PRIMARY KEY, body TEXT NOT NULL) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    server
        .exec(&format!(
            "CREATE USER dgp_reused_user WITH PASSWORD '{password}' ROLE readonly"
        ))
        .await
        .expect("create user");
    server
        .exec("GRANT WRITE ON dgp_user_docs TO dgp_reused_user")
        .await
        .expect("grant write to user");

    let (client_before, handle_before) = server
        .connect_as("dgp_reused_user", &password)
        .await
        .expect("connect before drop");
    client_before
        .simple_query("INSERT INTO dgp_user_docs (id, body) VALUES ('u1', 'allowed')")
        .await
        .expect("granted insert succeeds before DROP USER");
    drop(client_before);
    handle_before.abort();

    server
        .exec("DROP USER dgp_reused_user")
        .await
        .expect("drop user");

    let grants_after_drop = server
        .query_named_rows("SHOW PERMISSIONS ON dgp_user_docs")
        .await
        .expect("show permissions after drop user");
    assert!(
        !grants_after_drop
            .iter()
            .any(|row| row.get("grantee").map(String::as_str) == Some("user:dgp_reused_user")),
        "expected user grant removed on DROP USER, got: {grants_after_drop:?}"
    );

    server
        .exec(&format!(
            "CREATE USER dgp_reused_user WITH PASSWORD '{password}' ROLE readonly"
        ))
        .await
        .expect("recreate user with same username");

    let (client_after, handle_after) = server
        .connect_as("dgp_reused_user", &password)
        .await
        .expect("connect after recreate");

    let code = err_sqlstate(
        &client_after,
        "INSERT INTO dgp_user_docs (id, body) VALUES ('u2', 'denied')",
    )
    .await;
    assert_eq!(code, "42501");

    drop(client_after);
    handle_after.abort();

    let rows = server
        .query_text("SELECT id FROM dgp_user_docs")
        .await
        .expect("query collection");
    assert_eq!(rows, vec!["u1".to_string()]);
}
