// SPDX-License-Identifier: BUSL-1.1

//! Wire-level authorization tests for `REFRESH MATERIALIZED VIEW`.
//!
//! Re-materializing truncates and rebuilds the view's shared target
//! collection, so an ordinary `readwrite` writer lacking `Create` (or
//! `tenant_admin` in `tenant_admin` mode) must be refused with `42501` rather
//! than overwriting a shared view with only their own RLS-filtered slice.

use crate::harness::TestServer;

const PASSWORD: &str = "mv-refresh-authz-75";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_rw_user(server: &TestServer, user: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE readwrite"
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

async fn query_ids_as(server: &TestServer, user: &str, sql: &str) -> Vec<String> {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query as {user} '{sql}': {e}"));
    drop(client);
    handle.abort();
    msgs.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(String::from),
            _ => None,
        })
        .collect()
}

async fn exec_sql_result(server: &TestServer, sql: &str) -> QueryResult {
    server
        .client
        .simple_query(sql)
        .await
        .map(|_| ())
        .map_err(|e| {
            if let Some(db) = e.as_db_error() {
                (Some(db.code().code().to_string()), db.message().to_string())
            } else {
                (None, e.to_string())
            }
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_writer_cannot_refresh_shared_materialized_view_in_permission_or_mix_mode() {
    for mode in ["permission", "mix"] {
        let server = TestServer::start_with_ddl_authorization(mode).await;
        create_rw_user(&server, "mv_writer").await;

        server
            .exec(
                "CREATE COLLECTION mv_shared_src (id TEXT PRIMARY KEY, owner TEXT, amount INT) \
                 WITH (engine='document_strict')",
            )
            .await
            .expect("create src");
        server
            .exec(
                "INSERT INTO mv_shared_src (id, owner, amount) \
                 VALUES ('r1', 'alice', 100), ('r2', 'mv_writer', 5)",
            )
            .await
            .expect("seed rows");
        server
            .exec(
                "CREATE MATERIALIZED VIEW mv_shared ON mv_shared_src AS \
                 SELECT id, owner, amount FROM mv_shared_src",
            )
            .await
            .expect("create shared mv");
        server
            .exec("REFRESH MATERIALIZED VIEW mv_shared")
            .await
            .expect("superuser initial refresh");

        // RLS limits mv_writer to r2 only; an unauthorized refresh would wipe out r1.
        server
            .exec(
                "CREATE RLS POLICY mv_src_owner ON mv_shared_src FOR READ \
                 USING (owner = $auth.username)",
            )
            .await
            .expect("create rls policy");

        assert_denied_42501(
            exec_as(&server, "mv_writer", "REFRESH MATERIALIZED VIEW mv_shared").await,
            &format!("{mode}: writer lacking Create grant"),
        );

        let rows = server
            .query_rows("SELECT id FROM mv_shared ORDER BY id")
            .await
            .expect("read mv_shared");
        assert_eq!(
            rows,
            vec![vec!["r1".to_string()], vec!["r2".to_string()]],
            "{mode}: refused refresh must leave shared view contents intact"
        );

        // Authorized creator (granted CREATE COLLECTION) can refresh views.
        server
            .exec("GRANT CREATE COLLECTION ON DATABASE default TO mv_writer")
            .await
            .expect("grant create");
        server
            .exec(
                "CREATE MATERIALIZED VIEW mv_writer_view ON mv_shared_src AS \
                 SELECT id, owner, amount FROM mv_shared_src",
            )
            .await
            .expect("create mv_writer_view");
        exec_as(
            &server,
            "mv_writer",
            "REFRESH MATERIALIZED VIEW mv_writer_view",
        )
        .await
        .unwrap_or_else(|e| panic!("{mode}: granted creator refresh failed: {e:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenant_admin_mode_requires_tenant_admin_for_refresh_materialized_view() {
    let server = TestServer::start_with_ddl_authorization("tenant_admin").await;
    create_rw_user(&server, "mv_ta_writer").await;
    create_rw_user(&server, "mv_ta_admin").await;
    server
        .exec("GRANT ROLE tenant_admin TO mv_ta_admin")
        .await
        .expect("grant tenant_admin");

    server
        .exec("CREATE COLLECTION mv_ta_src (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("create src");
    server
        .exec("INSERT INTO mv_ta_src (id) VALUES ('k1')")
        .await
        .expect("insert");
    server
        .exec("CREATE MATERIALIZED VIEW mv_ta_view ON mv_ta_src AS SELECT id FROM mv_ta_src")
        .await
        .expect("create mv");

    assert_denied_42501(
        exec_as(
            &server,
            "mv_ta_writer",
            "REFRESH MATERIALIZED VIEW mv_ta_view",
        )
        .await,
        "tenant_admin: ordinary writer",
    );

    exec_as(
        &server,
        "mv_ta_admin",
        "REFRESH MATERIALIZED VIEW mv_ta_view",
    )
    .await
    .expect("tenant_admin user can refresh view");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn superuser_refresh_evaluates_rls_under_view_owner_identity() {
    let server = TestServer::start_with_ddl_authorization("permission").await;
    create_rw_user(&server, "alice").await;
    create_rw_user(&server, "bob").await;
    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO alice")
        .await
        .expect("grant create to alice");

    server
        .exec(
            "CREATE COLLECTION docs (id TEXT PRIMARY KEY, owner TEXT, secret TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create docs");
    server
        .exec(
            "INSERT INTO docs (id, owner, secret) \
             VALUES ('r1', 'alice', 'alice-data'), ('r2', 'mallory', 'mallory-secret')",
        )
        .await
        .expect("seed docs");
    server
        .exec("CREATE RLS POLICY docs_owner ON docs FOR READ USING (owner = $auth.username)")
        .await
        .expect("create rls policy");

    exec_as(
        &server,
        "alice",
        "CREATE MATERIALIZED VIEW peek ON docs AS SELECT id, owner, secret FROM docs",
    )
    .await
    .expect("alice creates peek");

    server
        .exec("REFRESH MATERIALIZED VIEW peek")
        .await
        .expect("superuser refreshes peek");

    assert_eq!(
        query_ids_as(&server, "alice", "SELECT id FROM peek ORDER BY id").await,
        vec!["r1".to_string()],
        "alice must only see her own row in peek"
    );
    assert_eq!(
        query_ids_as(&server, "bob", "SELECT id FROM peek ORDER BY id").await,
        vec!["r1".to_string()],
        "bob must not see mallory's RLS-hidden row after superuser refresh"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn superuser_refresh_after_late_rls_policy_uses_view_owner_identity() {
    let server = TestServer::start_with_ddl_authorization("permission").await;
    create_rw_user(&server, "alice").await;
    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO alice")
        .await
        .expect("grant create to alice");

    server
        .exec(
            "CREATE COLLECTION docs (id TEXT PRIMARY KEY, owner TEXT, secret TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create docs");
    server
        .exec(
            "INSERT INTO docs (id, owner, secret) \
             VALUES ('r1', 'alice', 'alice-data'), ('r2', 'mallory', 'mallory-secret')",
        )
        .await
        .expect("seed docs");

    exec_as(
        &server,
        "alice",
        "CREATE MATERIALIZED VIEW peek ON docs AS SELECT id, owner, secret FROM docs",
    )
    .await
    .expect("alice creates peek before rls policy");

    server
        .exec("CREATE RLS POLICY docs_owner ON docs FOR READ USING (owner = $auth.username)")
        .await
        .expect("add rls policy after view creation");

    server
        .exec("REFRESH MATERIALIZED VIEW peek")
        .await
        .expect("superuser refreshes peek");

    let rows = server
        .query_rows("SELECT id FROM peek ORDER BY id")
        .await
        .expect("query peek");
    assert_eq!(
        rows,
        vec![vec!["r1".to_string()]],
        "refresh must filter rows under alice's identity even when RLS was added later"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_fails_closed_when_view_owner_is_under_lockdown() {
    let server = TestServer::start_with_ddl_authorization("permission").await;
    create_rw_user(&server, "alice").await;
    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO alice")
        .await
        .expect("grant create to alice");

    server
        .exec("CREATE COLLECTION docs (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("create docs");
    server
        .exec("INSERT INTO docs (id) VALUES ('r1')")
        .await
        .expect("seed docs");

    exec_as(
        &server,
        "alice",
        "CREATE MATERIALIZED VIEW peek ON docs AS SELECT id FROM docs",
    )
    .await
    .expect("alice creates peek");

    server
        .exec("EMERGENCY LOCKDOWN REASON 'mv-owner-check' TRANSIENT")
        .await
        .expect("start lockdown");

    assert_denied_42501(
        exec_sql_result(&server, "REFRESH MATERIALIZED VIEW peek").await,
        "refresh with view owner under lockdown",
    );
}
