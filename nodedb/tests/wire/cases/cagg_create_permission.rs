// SPDX-License-Identifier: BUSL-1.1

//! Wire-level authorization tests for `CREATE CONTINUOUS AGGREGATE`.
//!
//! `CREATE CONTINUOUS AGGREGATE` must honor `[auth] ddl_authorization` via
//! `require_create_permission`, denying `readwrite` callers who lack
//! database `Create` (or `tenant_admin` in `tenant_admin` mode) with `42501`.

use crate::harness::TestServer;

const PASSWORD: &str = "cagg-perm-secret-74";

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permission_and_mix_modes_require_create_grant_for_continuous_aggregate() {
    for mode in ["permission", "mix"] {
        let server = TestServer::start_with_ddl_authorization(mode).await;
        create_rw_user(&server, "cagg_writer").await;

        server
            .exec(
                "CREATE COLLECTION cagg_src (ts BIGINT TIME_KEY, host TEXT, value FLOAT) \
                 WITH (engine='timeseries')",
            )
            .await
            .expect("create timeseries collection");

        assert_denied_42501(
            exec_as(
                &server,
                "cagg_writer",
                "CREATE CONTINUOUS AGGREGATE cagg_denied ON cagg_src BUCKET '1m' \
                 AGGREGATE SUM(value) GROUP BY host",
            )
            .await,
            &format!("{mode}: writer lacking Create grant"),
        );

        server
            .exec("GRANT CREATE COLLECTION ON DATABASE default TO cagg_writer")
            .await
            .expect("grant create collection");

        exec_as(
            &server,
            "cagg_writer",
            "CREATE CONTINUOUS AGGREGATE cagg_allowed ON cagg_src BUCKET '1m' \
             AGGREGATE SUM(value) GROUP BY host",
        )
        .await
        .unwrap_or_else(|e| panic!("{mode}: granted creator must succeed: {e:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenant_admin_mode_refuses_ordinary_writer_for_continuous_aggregate() {
    let server = TestServer::start_with_ddl_authorization("tenant_admin").await;
    create_rw_user(&server, "cagg_regular").await;
    create_rw_user(&server, "cagg_admin").await;
    server
        .exec("GRANT ROLE tenant_admin TO cagg_admin")
        .await
        .expect("grant tenant_admin");

    server
        .exec(
            "CREATE COLLECTION cagg_ta_src (ts BIGINT TIME_KEY, host TEXT, value FLOAT) \
             WITH (engine='timeseries')",
        )
        .await
        .expect("create timeseries collection");

    assert_denied_42501(
        exec_as(
            &server,
            "cagg_regular",
            "CREATE CONTINUOUS AGGREGATE cagg_ta_denied ON cagg_ta_src BUCKET '1m' \
             AGGREGATE COUNT(*) GROUP BY host",
        )
        .await,
        "tenant_admin: ordinary writer",
    );

    exec_as(
        &server,
        "cagg_admin",
        "CREATE CONTINUOUS AGGREGATE cagg_ta_ok ON cagg_ta_src BUCKET '1m' \
         AGGREGATE COUNT(*) GROUP BY host",
    )
    .await
    .expect("tenant_admin user can create continuous aggregate");
}
