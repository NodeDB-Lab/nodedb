// SPDX-License-Identifier: BUSL-1.1

//! A statement whose first effect precedes its catalog entry refuses on a failed record.
//!
//! The catalog chokepoints record too late for these, so each handler records first.
//! Each test covers one path shape: refused under a failing audit WAL, nothing landed,
//! and the same statement succeeds once the WAL is back.

use nodedb::types::DatabaseId;
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::CloneStatus;

use super::audit_intent_refusal::{assert_refused, exec, intent_rows, refuse_audit, restore_audit};

fn database_id(server: &TestServer, name: &str) -> DatabaseId {
    server
        .shared
        .credentials
        .catalog()
        .get_database_id_by_name(name)
        .expect("catalog lookup")
        .expect("the database exists")
}

/// `ALTER DATABASE ... MATERIALIZE` copies nothing behind a failed record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_leaves_a_clone_shadowed() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE refused_src",
        "USE DATABASE refused_src",
        "CREATE COLLECTION events (key STRING PRIMARY KEY, payload STRING) WITH (engine='kv')",
        "INSERT INTO events (key, payload) VALUES ('e1', 'data')",
        "USE DATABASE default",
        "CLONE DATABASE refused_clone FROM refused_src",
    ] {
        exec(&server, sql).await;
    }
    let materialize = "ALTER DATABASE refused_clone MATERIALIZE";
    let clone_status = || {
        let collections = server
            .shared
            .credentials
            .catalog()
            .load_all_collections(database_id(&server, "refused_clone"))
            .expect("catalog read");
        collections
            .into_iter()
            .find(|collection| collection.name == "events")
            .expect("the clone holds the collection")
            .clone_status
    };

    refuse_audit(&server);
    assert_refused(&server, materialize).await;
    assert!(
        matches!(clone_status(), CloneStatus::Shadowed),
        "a refused materialize copies nothing"
    );

    restore_audit(&server);
    exec(&server, materialize).await;
    assert!(!matches!(clone_status(), CloneStatus::Shadowed));
}

/// `DROP DATABASE ... FORCE` materializes no dependent clone behind a failed record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_leaves_dependent_clones_of_a_forced_drop_shadowed() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE drop_src",
        "USE DATABASE drop_src",
        "CREATE COLLECTION events (key STRING PRIMARY KEY, payload STRING) WITH (engine='kv')",
        "USE DATABASE default",
        "CLONE DATABASE drop_clone FROM drop_src",
    ] {
        exec(&server, sql).await;
    }

    refuse_audit(&server);
    assert_refused(&server, "DROP DATABASE drop_src FORCE").await;

    let collections = server
        .shared
        .credentials
        .catalog()
        .load_all_collections(database_id(&server, "drop_clone"))
        .expect("catalog read");
    assert!(
        collections
            .iter()
            .all(|collection| matches!(collection.clone_status, CloneStatus::Shadowed)),
        "a refused drop copies nothing into its clones"
    );
    database_id(&server, "drop_src");
}

/// A refused `MOVE TENANT` writes no journal entry and moves no collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_refuses_a_tenant_move() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE mv_src",
        "USE DATABASE mv_src",
        "CREATE TENANT refused_mv ID 10",
        "CREATE COLLECTION orders (order_id STRING PRIMARY KEY, amount STRING) WITH (engine='kv')",
        "INSERT INTO orders (order_id, amount) VALUES ('o1', '100')",
        "USE DATABASE default",
        "CREATE DATABASE mv_tgt",
        "USE DATABASE mv_tgt",
        "CREATE COLLECTION orders (order_id STRING PRIMARY KEY, amount STRING) WITH (engine='kv')",
        "USE DATABASE default",
    ] {
        exec(&server, sql).await;
    }
    let move_tenant = "MOVE TENANT refused_mv FROM mv_src TO mv_tgt";
    let catalog = server.shared.credentials.catalog();

    refuse_audit(&server);
    assert_refused(&server, move_tenant).await;
    assert!(
        catalog
            .move_tenant_journal_scan_all()
            .expect("read the journal")
            .is_empty(),
        "a refused move writes no journal entry"
    );
    assert!(
        catalog
            .load_all_collections(database_id(&server, "mv_src"))
            .expect("catalog read")
            .iter()
            .any(|collection| collection.name == "orders" && collection.is_active),
        "a refused move leaves the source collection"
    );

    restore_audit(&server);
    exec(&server, move_tenant).await;
}

/// A sorted index keeps its tree and its records behind a failed record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_refuses_engine_first_index_changes() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION board (id STRING PRIMARY KEY, score INT) WITH (engine='kv')",
    )
    .await;
    exec(&server, "INSERT INTO board (id, score) VALUES ('p1', 10)").await;
    let create = "CREATE SORTED INDEX board_idx ON board (score DESC) KEY id";
    let topk = "SELECT * FROM TOPK(board_idx, 10)";

    refuse_audit(&server);
    assert_refused(&server, create).await;
    assert!(
        server.query_rows(topk).await.unwrap_or_default().is_empty(),
        "a refused create builds no tree"
    );

    restore_audit(&server);
    exec(&server, create).await;

    refuse_audit(&server);
    assert_refused(&server, "DROP SORTED INDEX board_idx").await;
    assert_refused(&server, "DROP INDEX board_idx").await;
    let rows = server.query_rows(topk).await.expect("the tree survives");
    assert_eq!(rows.len(), 1, "a refused drop keeps the tree: {rows:?}");

    restore_audit(&server);
    exec(&server, "DROP SORTED INDEX board_idx").await;
}

/// A re-CREATE over a soft-deleted collection purges nothing behind a failed record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_keeps_the_soft_deleted_collection_a_create_replaces() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION recreated (id TEXT PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO recreated (id, name) VALUES ('kept_row', 'kept')",
        "DROP COLLECTION recreated",
    ] {
        exec(&server, sql).await;
    }

    refuse_audit(&server);
    assert_refused(
        &server,
        "CREATE COLLECTION recreated (id TEXT PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
    )
    .await;

    restore_audit(&server);
    exec(&server, "UNDROP COLLECTION recreated").await;
    let rows = server
        .query_text("SELECT id FROM recreated")
        .await
        .expect("read the undropped collection");
    assert!(
        format!("{rows:?}").contains("kept_row"),
        "the old rows survive: {rows:?}"
    );
}

/// Statements on an in-memory store refuse, and a lockdown still runs during the outage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_refuses_an_unlock_and_a_delegation_but_not_a_lockdown() {
    let server = TestServer::start().await;
    let delegate = "DELEGATE AUTH USER 'bob' AS AUTH USER 'alice' SCOPES 'read' REASON 'test'";

    refuse_audit(&server);
    assert_refused(&server, delegate).await;
    assert!(
        server
            .shared
            .impersonation
            .delegated_scopes("bob")
            .is_empty()
    );

    // A lockdown takes two admins. This approval is the first, and the statement is the second.
    server
        .shared
        .emergency
        .submit_two_party_approval("EMERGENCY LOCKDOWN|PERSIST|6f7574616765", "first_admin");
    exec(&server, "EMERGENCY LOCKDOWN REASON 'outage' PERSIST").await;
    assert!(server.shared.emergency.is_locked_down());
    assert_refused(&server, "EMERGENCY UNLOCK").await;
    assert!(
        server.shared.emergency.is_locked_down(),
        "a refused unlock keeps the lockdown"
    );

    restore_audit(&server);
    exec(&server, "EMERGENCY UNLOCK").await;
    assert!(!server.shared.emergency.is_locked_down());
    exec(&server, delegate).await;
    assert_eq!(
        server.shared.impersonation.delegated_scopes("bob"),
        ["read"]
    );
}

/// A refused tenant override leaves the session on its identity's tenant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_record_refuses_a_session_tenant_override() {
    let server = TestServer::start().await;
    exec(&server, "CREATE TENANT refused_override ID 11").await;
    let set_tenant = "SET TENANT = 'refused_override'";

    refuse_audit(&server);
    assert_refused(&server, set_tenant).await;
    let before = intent_rows(&server, "tenant switched");

    restore_audit(&server);
    exec(&server, set_tenant).await;
    assert_eq!(intent_rows(&server, "tenant switched"), before + 1);
}

/// `IMPERSONATE AUTH USER` and `DROP TENANT` enforce two-party approval once two
/// active superusers exist, while single-superuser clusters do not deadlock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_party_auth_enforced_for_impersonation_and_drop_tenant_with_two_superusers() {
    let server = TestServer::start().await;

    // Single active superuser: DROP TENANT proceeds without waiting for a second admin.
    exec(&server, "CREATE TENANT single_su_t ID 900").await;
    exec(&server, "DROP TENANT single_su_t").await;
    assert!(
        server
            .shared
            .credentials
            .catalog()
            .find_tenant_by_name("single_su_t")
            .expect("catalog read")
            .is_none()
    );

    // Add a second active superuser; two-party approval is now required.
    let su2_pw = runtime_password();
    exec(
        &server,
        &format!("CREATE USER su2 WITH PASSWORD '{su2_pw}' ROLE SUPERUSER"),
    )
    .await;
    let su1_id = server
        .shared
        .credentials
        .get_user("nodedb")
        .expect("nodedb user")
        .user_id
        .to_string();
    let su2_id = server
        .shared
        .credentials
        .get_user("su2")
        .expect("su2 user")
        .user_id
        .to_string();
    let (su2_client, su2_conn) = server
        .connect_as("su2", &su2_pw)
        .await
        .expect("connect as su2");

    // First approval for IMPERSONATE AUTH USER 'bob' from su1 returns 42000 and starts nothing.
    let err1 = server
        .exec("IMPERSONATE AUTH USER 'bob'")
        .await
        .expect_err("first impersonation approval must be pending");
    assert!(
        err1.contains("42000"),
        "expected SQLSTATE 42000, got: {err1}"
    );
    assert!(
        server
            .shared
            .impersonation
            .get_impersonation(&su1_id)
            .is_none()
    );

    // Repeating by the same superuser remains pending (42000).
    let err_repeat = server
        .exec("IMPERSONATE AUTH USER 'bob'")
        .await
        .expect_err("repeat by same admin must remain pending");
    assert!(
        err_repeat.contains("42000"),
        "expected SQLSTATE 42000, got: {err_repeat}"
    );
    assert!(
        server
            .shared
            .impersonation
            .get_impersonation(&su1_id)
            .is_none()
    );

    // Second distinct superuser completes the two-party approval.
    su2_client
        .simple_query("IMPERSONATE AUTH USER 'bob'")
        .await
        .expect("second superuser approval must succeed");
    assert_eq!(
        server
            .shared
            .impersonation
            .get_impersonation(&su2_id)
            .expect("active impersonation")
            .target_user_id,
        "bob"
    );
    su2_client
        .simple_query("STOP IMPERSONATION")
        .await
        .expect("stop impersonation");

    // First approval for DROP TENANT from su1 returns 42000 and leaves the tenant intact.
    exec(&server, "CREATE TENANT two_party_t ID 901").await;
    let drop_err1 = server
        .exec("DROP TENANT two_party_t")
        .await
        .expect_err("first drop tenant approval must be pending");
    assert!(
        drop_err1.contains("42000"),
        "expected SQLSTATE 42000, got: {drop_err1}"
    );
    assert!(
        server
            .shared
            .credentials
            .catalog()
            .find_tenant_by_name("two_party_t")
            .expect("catalog read")
            .is_some()
    );

    // Repeating by the same superuser remains pending (42000).
    let drop_repeat = server
        .exec("DROP TENANT two_party_t")
        .await
        .expect_err("repeat drop by same admin must remain pending");
    assert!(
        drop_repeat.contains("42000"),
        "expected SQLSTATE 42000, got: {drop_repeat}"
    );

    // Second distinct superuser (even using the numeric id) completes the drop.
    su2_client
        .simple_query("DROP TENANT 901")
        .await
        .expect("second superuser approval must drop tenant");
    assert!(
        server
            .shared
            .credentials
            .catalog()
            .find_tenant_by_name("two_party_t")
            .expect("catalog read")
            .is_none()
    );

    drop(su2_client);
    su2_conn.abort();
}

/// A password built at run time, so no fixed value reaches a credential call.
fn runtime_password() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()));
    let seed = nanos ^ (u64::from(std::process::id()) << 24);
    (0..16u32)
        .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
        .collect()
}
