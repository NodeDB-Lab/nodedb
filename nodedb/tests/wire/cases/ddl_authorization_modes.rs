// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire tests across all four primary `[auth] ddl_authorization`
//! modes: `"open"`, `"tenant_admin"`, `"permission"`, and `"mix"`.

use crate::harness::TestServer;

const PASSWORD: &str = "ddl-modes-secret-42";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_user(server: &TestServer, user: &str) {
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .unwrap_or_else(|e| panic!("grant readwrite to {user}: {e}"));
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

fn assert_denied(result: QueryResult, context: &str, needle: &str) {
    let (sqlstate, msg) = match result {
        Ok(()) => panic!("{context} must be denied with 42501, but succeeded"),
        Err(err) => err,
    };
    assert_eq!(
        sqlstate.as_deref(),
        Some("42501"),
        "{context} must fail with SQLSTATE 42501, got ({sqlstate:?}, {msg})"
    );
    assert!(
        msg.contains("permission denied") && msg.contains(needle),
        "{context} must mention 'permission denied' and '{needle}', got: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_mode_allows_regular_user_all_ddl() {
    let server = TestServer::start_with_ddl_authorization("open").await;
    create_user(&server, "open_user").await;

    for sql in [
        "CREATE COLLECTION open_coll",
        "CREATE COLLECTION IF NOT EXISTS open_coll",
        "CREATE TABLE open_tbl (id TEXT, amount INT)",
        "ALTER COLLECTION open_coll ADD COLUMN note TEXT",
        "CREATE MATERIALIZED VIEW open_mv ON open_tbl AS SELECT id, amount FROM open_tbl",
        "CREATE SEQUENCE open_seq START 1 INCREMENT 1",
        "ALTER SEQUENCE open_seq RESTART WITH 10",
        "DROP SEQUENCE open_seq",
    ] {
        exec_as(&server, "open_user", sql)
            .await
            .unwrap_or_else(|e| panic!("open mode must permit '{sql}': {e:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenant_admin_mode_requires_tenant_admin_even_with_grants_or_ownership() {
    let server = TestServer::start_with_ddl_authorization("tenant_admin").await;
    create_user(&server, "ta_regular").await;
    create_user(&server, "ta_admin").await;

    // Temporary tenant_admin creates a collection, then loses the role so
    // ta_regular is its recorded owner without TenantAdmin.
    server
        .exec("GRANT ROLE tenant_admin TO ta_regular")
        .await
        .expect("grant temp tenant_admin");
    exec_as(&server, "ta_regular", "CREATE COLLECTION ta_owned")
        .await
        .expect("temp admin creates collection");
    server
        .exec("REVOKE ROLE tenant_admin FROM ta_regular")
        .await
        .expect("revoke tenant_admin");

    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO ta_regular")
        .await
        .expect("grant db create");
    server
        .exec("GRANT ALTER ON ta_owned TO ta_regular")
        .await
        .expect("grant collection alter");
    server
        .exec("GRANT ADMIN ON TENANT 1 TO ta_regular")
        .await
        .expect("grant tenant admin perm");
    server
        .exec("GRANT ROLE tenant_admin TO ta_admin")
        .await
        .expect("grant tenant_admin role");

    server
        .exec("CREATE TABLE ta_tbl_src (id TEXT, amount INT)")
        .await
        .expect("superuser creates table");
    server
        .exec("CREATE SEQUENCE ta_existing_seq START 1")
        .await
        .expect("superuser creates sequence");

    for (sql, what) in [
        ("CREATE COLLECTION ta_denied_coll", "CREATE COLLECTION"),
        (
            "CREATE COLLECTION IF NOT EXISTS ta_owned",
            "CREATE COLLECTION IF NOT EXISTS existing",
        ),
        (
            "CREATE COLLECTION IF NOT EXISTS ta_missing",
            "CREATE COLLECTION IF NOT EXISTS missing",
        ),
        ("CREATE TABLE ta_denied_tbl (id TEXT)", "CREATE TABLE"),
        (
            "ALTER COLLECTION ta_owned ADD COLUMN note TEXT",
            "ALTER COLLECTION by non-admin owner",
        ),
        (
            "CREATE MATERIALIZED VIEW ta_denied_mv ON ta_tbl_src AS SELECT id FROM ta_tbl_src",
            "CREATE MATERIALIZED VIEW",
        ),
        ("CREATE SEQUENCE ta_denied_seq START 1", "CREATE SEQUENCE"),
        (
            "CREATE SEQUENCE IF NOT EXISTS ta_existing_seq",
            "CREATE SEQUENCE IF NOT EXISTS existing",
        ),
        (
            "ALTER SEQUENCE ta_existing_seq RESTART WITH 5",
            "ALTER SEQUENCE",
        ),
        ("DROP SEQUENCE ta_existing_seq", "DROP SEQUENCE"),
    ] {
        assert_denied(
            exec_as(&server, "ta_regular", sql).await,
            what,
            "tenant_admin",
        );
    }

    for sql in [
        "CREATE COLLECTION ta_admin_coll",
        "CREATE TABLE ta_admin_tbl (id TEXT, amount INT)",
        "ALTER COLLECTION ta_owned ADD COLUMN note TEXT",
        "CREATE MATERIALIZED VIEW ta_admin_mv ON ta_admin_tbl AS SELECT id, amount FROM ta_admin_tbl",
        "CREATE SEQUENCE ta_admin_seq START 1",
        "ALTER SEQUENCE ta_admin_seq RESTART WITH 2",
        "DROP SEQUENCE ta_admin_seq",
    ] {
        exec_as(&server, "ta_admin", sql)
            .await
            .unwrap_or_else(|e| panic!("tenant_admin must succeed for '{sql}': {e:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_mode_requires_explicit_database_object_and_tenant_grants() {
    let server = TestServer::start_with_ddl_authorization("permission").await;
    create_user(&server, "perm_user").await;

    server
        .exec("CREATE COLLECTION perm_other_coll")
        .await
        .expect("superuser creates collection");
    server
        .exec("CREATE TABLE perm_mv_src (id TEXT, val INT)")
        .await
        .expect("superuser creates mv source");
    server
        .exec("CREATE SEQUENCE perm_seq START 1")
        .await
        .expect("superuser creates sequence");

    for (sql, needle) in [
        ("CREATE COLLECTION perm_denied_coll", "Create"),
        ("CREATE COLLECTION IF NOT EXISTS perm_other_coll", "Create"),
        ("CREATE COLLECTION IF NOT EXISTS perm_missing", "Create"),
        ("CREATE TABLE perm_denied_tbl (id TEXT)", "Create"),
        ("CREATE TABLE IF NOT EXISTS perm_mv_src (id TEXT)", "Create"),
        (
            "CREATE MATERIALIZED VIEW perm_denied_mv ON perm_mv_src AS SELECT id FROM perm_mv_src",
            "Create",
        ),
        (
            "ALTER COLLECTION perm_other_coll ADD COLUMN c TEXT",
            "Alter",
        ),
        ("CREATE SEQUENCE perm_denied_seq START 1", "Admin"),
        ("CREATE SEQUENCE IF NOT EXISTS perm_seq", "Admin"),
        ("ALTER SEQUENCE perm_seq RESTART WITH 3", "Admin"),
        ("DROP SEQUENCE perm_seq", "Admin"),
    ] {
        assert_denied(exec_as(&server, "perm_user", sql).await, sql, needle);
    }

    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO perm_user")
        .await
        .expect("grant create on database");
    for sql in [
        "CREATE COLLECTION perm_ok_coll",
        "CREATE COLLECTION IF NOT EXISTS perm_ok_coll",
        "CREATE TABLE perm_ok_tbl (id TEXT, amount INT)",
        "CREATE MATERIALIZED VIEW perm_ok_mv ON perm_mv_src AS SELECT id, val FROM perm_mv_src",
    ] {
        exec_as(&server, "perm_user", sql)
            .await
            .unwrap_or_else(|e| panic!("Create grant must permit '{sql}': {e:?}"));
    }

    assert_denied(
        exec_as(
            &server,
            "perm_user",
            "ALTER COLLECTION perm_other_coll ADD COLUMN c TEXT",
        )
        .await,
        "ALTER before grant",
        "Alter",
    );
    assert_denied(
        exec_as(
            &server,
            "perm_user",
            "CREATE SEQUENCE perm_denied_seq START 1",
        )
        .await,
        "CREATE SEQUENCE before Admin grant",
        "Admin",
    );

    server
        .exec("GRANT ALTER ON perm_other_coll TO perm_user")
        .await
        .expect("grant alter on collection");
    exec_as(
        &server,
        "perm_user",
        "ALTER COLLECTION perm_other_coll ADD COLUMN c TEXT",
    )
    .await
    .expect("Alter grant allows ALTER COLLECTION");

    server
        .exec("GRANT ADMIN ON TENANT 1 TO perm_user")
        .await
        .expect("grant tenant admin permission");
    for sql in [
        "CREATE SEQUENCE perm_ok_seq START 1",
        "ALTER SEQUENCE perm_ok_seq RESTART WITH 8",
        "DROP SEQUENCE perm_ok_seq",
    ] {
        exec_as(&server, "perm_user", sql)
            .await
            .unwrap_or_else(|e| panic!("Admin grant must permit '{sql}': {e:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_mode_requires_create_grant_and_owner_or_tenant_admin() {
    let server = TestServer::start_with_ddl_authorization("mix").await;
    create_user(&server, "mix_alice").await;
    create_user(&server, "mix_bob").await;
    create_user(&server, "mix_admin").await;

    server
        .exec("GRANT ROLE tenant_admin TO mix_admin")
        .await
        .expect("grant tenant_admin");
    server
        .exec("CREATE COLLECTION mix_su_coll")
        .await
        .expect("superuser creates collection");
    server
        .exec("CREATE TABLE mix_mv_src (id TEXT, amount INT)")
        .await
        .expect("superuser creates mv source");

    for sql in [
        "CREATE COLLECTION mix_denied",
        "CREATE COLLECTION IF NOT EXISTS mix_su_coll",
        "CREATE COLLECTION IF NOT EXISTS mix_missing",
        "CREATE TABLE mix_denied_tbl (id TEXT)",
        "CREATE MATERIALIZED VIEW mix_denied_mv ON mix_mv_src AS SELECT id FROM mix_mv_src",
    ] {
        assert_denied(exec_as(&server, "mix_alice", sql).await, sql, "Create");
    }

    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO mix_alice")
        .await
        .expect("grant create on database");
    for sql in [
        "CREATE COLLECTION mix_alice_coll",
        "CREATE TABLE mix_alice_tbl (id TEXT, amount INT)",
        "ALTER COLLECTION mix_alice_coll ADD COLUMN note TEXT",
        "CREATE MATERIALIZED VIEW mix_alice_mv ON mix_mv_src AS SELECT id, amount FROM mix_mv_src",
    ] {
        exec_as(&server, "mix_alice", sql)
            .await
            .unwrap_or_else(|e| panic!("mix mode creator must succeed for '{sql}': {e:?}"));
    }

    // Explicit ALTER grant on mix_alice_coll must NOT allow mix_bob in mix mode.
    server
        .exec("GRANT ALTER ON mix_alice_coll TO mix_bob")
        .await
        .expect("grant alter");
    assert_denied(
        exec_as(
            &server,
            "mix_bob",
            "ALTER COLLECTION mix_alice_coll ADD COLUMN sneaky TEXT",
        )
        .await,
        "non-owner ALTER in mix mode",
        "owner",
    );

    // Tenant-wide Admin permission grant is insufficient in mix mode; requires TenantAdmin role.
    server
        .exec("GRANT ADMIN ON TENANT 1 TO mix_alice")
        .await
        .expect("grant tenant admin perm");
    assert_denied(
        exec_as(
            &server,
            "mix_alice",
            "CREATE SEQUENCE mix_denied_seq START 1",
        )
        .await,
        "CREATE SEQUENCE without tenant_admin in mix mode",
        "tenant_admin",
    );

    for sql in [
        "CREATE SEQUENCE mix_seq START 1",
        "ALTER SEQUENCE mix_seq RESTART WITH 9",
        "DROP SEQUENCE mix_seq",
        "ALTER COLLECTION mix_alice_coll ADD COLUMN by_admin TEXT",
    ] {
        exec_as(&server, "mix_admin", sql)
            .await
            .unwrap_or_else(|e| panic!("tenant_admin in mix mode must succeed for '{sql}': {e:?}"));
    }
}
