// SPDX-License-Identifier: BUSL-1.1

//! Wire-level authorization tests for `CREATE GRAPH INDEX`.
//!
//! Building a graph index scans every document and creates collection-level
//! graph index edges, so the caller must satisfy `require_owner_or_admin`
//! (respecting `[auth] ddl_authorization`) AND hold `Permission::Read` on
//! the target collection.

use crate::harness::TestServer;

const PASSWORD: &str = "gi-authz-secret-71";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_role_user(server: &TestServer, user: &str, role: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE {role}"
        ))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
}

async fn exec_as(server: &TestServer, user: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        if let Some(db) = e.as_db_error() {
            (Some(db.code().code().to_string()), db.message().to_string())
        } else {
            (None, e.to_string())
        }
    });
    drop(client);
    handle.abort();
    result
}

fn assert_denied_42501(res: QueryResult, context: &str) {
    match res {
        Ok(()) => panic!("{context}: expected 42501 permission denied, but succeeded"),
        Err((sqlstate, msg)) => assert_eq!(
            sqlstate.as_deref(),
            Some("42501"),
            "{context}: expected 42501, got ({sqlstate:?}, {msg})"
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_mode_requires_alter_and_read_on_collection() {
    let server = TestServer::start_with_ddl_authorization("permission").await;
    server
        .exec("CREATE ROLE gi_nobody")
        .await
        .expect("create role");
    create_role_user(&server, "gi_perm_reader", "readwrite").await;
    create_role_user(&server, "gi_perm_stranger", "gi_nobody").await;

    server
        .exec("CREATE COLLECTION gi_perm_orgs")
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO gi_perm_orgs { id: 'emp1', parent: 'ceo' }")
        .await
        .expect("seed row");

    // `readwrite` has Read, but lacks Alter on `gi_perm_orgs`.
    assert_denied_42501(
        exec_as(
            &server,
            "gi_perm_reader",
            "CREATE GRAPH INDEX gi_r_idx ON gi_perm_orgs (parent -> id)",
        )
        .await,
        "reader lacking Alter in permission mode",
    );

    // Non-existent target still returns 42501 rather than 42P01 when caller lacks Alter.
    assert_denied_42501(
        exec_as(
            &server,
            "gi_perm_reader",
            "CREATE GRAPH INDEX gi_ghost_idx ON gi_missing_coll (parent -> id)",
        )
        .await,
        "reader probing absent collection in permission mode",
    );

    // Granting ALTER without SELECT to custom-role stranger must still refuse Read.
    server
        .exec("GRANT ALTER ON gi_perm_orgs TO gi_perm_stranger")
        .await
        .expect("grant alter");
    assert_denied_42501(
        exec_as(
            &server,
            "gi_perm_stranger",
            "CREATE GRAPH INDEX gi_s_idx ON gi_perm_orgs (parent -> id)",
        )
        .await,
        "caller with Alter but no Read",
    );

    server
        .exec("GRANT SELECT ON gi_perm_orgs TO gi_perm_stranger")
        .await
        .expect("grant select");
    exec_as(
        &server,
        "gi_perm_stranger",
        "CREATE GRAPH INDEX gi_s_ok_idx ON gi_perm_orgs (parent -> id)",
    )
    .await
    .expect("caller with both Alter and Read succeeds in permission mode");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owner_mode_refuses_non_owner_reader_and_allows_owner() {
    let server = TestServer::start_with_ddl_authorization("owner").await;
    create_role_user(&server, "gi_alice", "readwrite").await;
    create_role_user(&server, "gi_bob", "readwrite").await;

    exec_as(&server, "gi_alice", "CREATE COLLECTION gi_own_orgs")
        .await
        .expect("alice creates collection");
    exec_as(
        &server,
        "gi_alice",
        "INSERT INTO gi_own_orgs { id: 'emp1', parent: 'ceo' }",
    )
    .await
    .expect("alice inserts row");

    // Bob holds Read (via ReadWrite), even ALTER grant is insufficient in `owner` mode.
    assert_denied_42501(
        exec_as(
            &server,
            "gi_bob",
            "CREATE GRAPH INDEX gi_bob_idx ON gi_own_orgs (parent -> id)",
        )
        .await,
        "non-owner reader in owner mode",
    );

    server
        .exec("GRANT ALTER ON gi_own_orgs TO gi_bob")
        .await
        .expect("grant alter");
    assert_denied_42501(
        exec_as(
            &server,
            "gi_bob",
            "CREATE GRAPH INDEX gi_bob_idx ON gi_own_orgs (parent -> id)",
        )
        .await,
        "non-owner with Alter grant in owner mode",
    );

    exec_as(
        &server,
        "gi_alice",
        "CREATE GRAPH INDEX gi_alice_idx ON gi_own_orgs (parent -> id)",
    )
    .await
    .expect("collection owner can create graph index");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_mode_still_requires_collection_read() {
    let server = TestServer::start().await;
    server
        .exec("CREATE ROLE gi_open_nobody")
        .await
        .expect("create role");
    create_role_user(&server, "gi_open_stranger", "gi_open_nobody").await;

    server
        .exec("CREATE COLLECTION gi_open_orgs")
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO gi_open_orgs { id: 'emp1', parent: 'ceo' }")
        .await
        .expect("seed row");

    assert_denied_42501(
        exec_as(
            &server,
            "gi_open_stranger",
            "CREATE GRAPH INDEX gi_open_denied ON gi_open_orgs (parent -> id)",
        )
        .await,
        "ungranted custom role lacking Read in open mode",
    );

    server
        .exec("GRANT SELECT ON gi_open_orgs TO gi_open_stranger")
        .await
        .expect("grant select");
    exec_as(
        &server,
        "gi_open_stranger",
        "CREATE GRAPH INDEX gi_open_ok ON gi_open_orgs (parent -> id)",
    )
    .await
    .expect("caller granted Read succeeds in open mode");
}
