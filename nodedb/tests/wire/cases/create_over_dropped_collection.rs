// SPDX-License-Identifier: BUSL-1.1

//! Wire-level tests for `CREATE COLLECTION` / `CREATE TABLE` over a
//! soft-dropped collection:
//!
//! 1. Options, flags, and constraints are validated BEFORE purging the
//!    soft-dropped incarnation so invalid DDL leaves the dropped data
//!    recoverable via `UNDROP COLLECTION`.
//! 2. Replacing a soft-dropped collection requires owning it (or `tenant_admin`
//!    / superuser) even when `[auth] ddl_authorization = "open"`, while
//!    preserving `ddl_authorization = "open"` for fresh collections.

use crate::harness::TestServer;

const PASSWORD: &str = "cod-secret-76";

type QueryResult = Result<Vec<Vec<String>>, (Option<String>, String)>;

async fn create_role_user(server: &TestServer, user: &str, role: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE {role}"
        ))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
}

async fn query_as(server: &TestServer, user: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = match client.simple_query(sql).await {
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
        Err(e) => Err(if let Some(db) = e.as_db_error() {
            (Some(db.code().code().to_string()), db.message().to_string())
        } else {
            (None, e.to_string())
        }),
    };
    drop(client);
    handle.abort();
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_create_over_dropped_collection_does_not_purge_recovery_state() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION cod_invalid (id TEXT PRIMARY KEY, note TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO cod_invalid (id, note) VALUES ('k1', 'keep-me')")
        .await
        .expect("seed row");
    server
        .exec("DROP COLLECTION cod_invalid")
        .await
        .expect("soft-drop collection");

    for bad_create in [
        "CREATE COLLECTION cod_invalid WITH (engine='bogus_engine')",
        "CREATE COLLECTION cod_invalid HASH_CHAIN",
        "CREATE COLLECTION cod_invalid (id TEXT PRIMARY KEY, note TEXT) WITH (crdt='not_bool')",
        "CREATE COLLECTION cod_invalid (a TEXT PRIMARY KEY, b INT PRIMARY KEY) WITH (engine='document_strict')",
    ] {
        server
            .exec(bad_create)
            .await
            .expect_err(&format!("invalid CREATE must fail: {bad_create}"));
    }

    server
        .exec("UNDROP COLLECTION cod_invalid")
        .await
        .expect("UNDROP must succeed after failed CREATE attempts");
    let rows = server
        .query_rows("SELECT id, note FROM cod_invalid")
        .await
        .expect("query restored rows");
    assert_eq!(rows, vec![vec!["k1".to_string(), "keep-me".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_serial_sequence_name_refuses_the_create_and_keeps_undrop() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION cod_serial (id TEXT PRIMARY KEY, note TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO cod_serial (id, note) VALUES ('k1', 'keep-me')",
        "DROP COLLECTION cod_serial",
        "CREATE SEQUENCE cod_serial_id_seq",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let refused = server
        .exec("CREATE COLLECTION cod_serial (id SERIAL PRIMARY KEY, note TEXT)")
        .await
        .expect_err("the sequence name is held");
    assert!(refused.contains("cod_serial_id_seq"), "{refused}");

    server
        .exec("UNDROP COLLECTION cod_serial")
        .await
        .expect("UNDROP after the refused CREATE");
    let rows = server
        .query_rows("SELECT id, note FROM cod_serial")
        .await
        .expect("query restored rows");
    assert_eq!(rows, vec![vec!["k1".to_string(), "keep-me".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_and_permission_modes_block_non_owner_purging_dropped_collection() {
    // Open mode: non-owner can create NEW collections freely, yet CANNOT replace/purge another
    // user's soft-dropped collection.
    let open = TestServer::start().await;
    create_role_user(&open, "cod_alice", "readwrite").await;
    create_role_user(&open, "cod_bob", "readwrite").await;
    create_role_user(&open, "cod_admin", "tenant_admin").await;

    query_as(&open, "cod_bob", "CREATE COLLECTION cod_bob_fresh")
        .await
        .expect("open mode must still allow creating fresh collections");

    query_as(
        &open,
        "cod_alice",
        "CREATE COLLECTION cod_alice_docs (id TEXT PRIMARY KEY, val TEXT) WITH (engine='document_strict')",
    )
    .await
    .expect("alice creates collection");
    query_as(
        &open,
        "cod_alice",
        "INSERT INTO cod_alice_docs (id, val) VALUES ('a1', 'important')",
    )
    .await
    .expect("alice inserts row");
    query_as(&open, "cod_alice", "DROP COLLECTION cod_alice_docs")
        .await
        .expect("alice drops collection");

    let (code, msg) = query_as(&open, "cod_bob", "CREATE COLLECTION cod_alice_docs")
        .await
        .expect_err("non-owner bob must be refused replacing alice's dropped collection");
    assert_eq!(code.as_deref(), Some("42501"), "got ({code:?}, {msg})");

    // Failed CREATE by Bob left Alice's dropped data intact for UNDROP.
    query_as(&open, "cod_alice", "UNDROP COLLECTION cod_alice_docs")
        .await
        .expect("alice restores her untouched dropped collection");
    let restored = query_as(&open, "cod_alice", "SELECT id, val FROM cod_alice_docs")
        .await
        .expect("alice queries restored rows");
    assert_eq!(
        restored,
        vec![vec!["a1".to_string(), "important".to_string()]]
    );

    // Owner CAN re-CREATE over their own dropped collection (starting fresh).
    query_as(&open, "cod_alice", "DROP COLLECTION cod_alice_docs")
        .await
        .expect("alice re-drops");
    query_as(&open, "cod_alice", "CREATE COLLECTION cod_alice_docs")
        .await
        .expect("owner replaces own dropped collection");
    let fresh = query_as(&open, "cod_alice", "SELECT id FROM cod_alice_docs")
        .await
        .expect("query empty replacement");
    assert!(fresh.is_empty(), "replacement must start empty: {fresh:?}");

    // Tenant admin (and superuser) can replace another user's dropped collection.
    query_as(&open, "cod_alice", "DROP COLLECTION cod_alice_docs")
        .await
        .expect("alice drops again");
    query_as(&open, "cod_admin", "CREATE COLLECTION cod_alice_docs")
        .await
        .expect("tenant_admin replaces dropped collection");

    // Permission mode: Create grant allows creating fresh collections, NOT purging Bob's dropped one.
    let perm = TestServer::start_with_ddl_authorization("permission").await;
    create_role_user(&perm, "cod_p_owner", "readwrite").await;
    create_role_user(&perm, "cod_p_other", "readwrite").await;
    perm.exec("GRANT CREATE COLLECTION ON DATABASE default TO cod_p_owner")
        .await
        .expect("grant owner create");
    perm.exec("GRANT CREATE COLLECTION ON DATABASE default TO cod_p_other")
        .await
        .expect("grant other create");

    query_as(&perm, "cod_p_owner", "CREATE COLLECTION cod_perm_coll")
        .await
        .expect("owner creates collection");
    query_as(&perm, "cod_p_owner", "DROP COLLECTION cod_perm_coll")
        .await
        .expect("owner drops collection");
    let (code, msg) = query_as(&perm, "cod_p_other", "CREATE COLLECTION cod_perm_coll")
        .await
        .expect_err(
            "Create grant alone must not allow replacing another user's dropped collection",
        );
    assert_eq!(code.as_deref(), Some("42501"), "got ({code:?}, {msg})");
}
