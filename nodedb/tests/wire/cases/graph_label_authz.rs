// SPDX-License-Identifier: BUSL-1.1

//! Wire-level authorization tests for `GRAPH LABEL` and `GRAPH UNLABEL`.
//!
//! Node labels mutate persisted graph state in the session database and
//! therefore require `Permission::Write` on the database, refusing
//! `readonly` and ungranted users with SQLSTATE `42501`.

use crate::harness::TestServer;

const PASSWORD: &str = "gl-authz-secret-72";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_role_user(server: &TestServer, user: &str, role: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE {role}"
        ))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
}

async fn exec_as(server: &TestServer, user: &str, database: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as_database(user, PASSWORD, database)
        .await
        .unwrap_or_else(|e| panic!("connect as {user} on {database}: {e}"));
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
async fn readonly_and_custom_users_cannot_label_or_unlabel_nodes() {
    let (server, db) = TestServer::with_database("gl_authz_db").await;
    server
        .exec("CREATE ROLE gl_nobody")
        .await
        .expect("create role");
    create_role_user(&server, "gl_ro", "readonly").await;
    create_role_user(&server, "gl_rw", "readwrite").await;
    create_role_user(&server, "gl_stranger", "gl_nobody").await;

    for user in ["gl_ro", "gl_rw", "gl_stranger"] {
        server
            .exec(&format!("GRANT ALL ON DATABASE {db} TO {user}"))
            .await
            .expect("grant db");
    }

    // Superuser seeds an initial label in both default and named database.
    server
        .exec("GRAPH LABEL 'alice' AS 'Person'")
        .await
        .expect("superuser label in named db");

    for user in ["gl_ro", "gl_stranger"] {
        for database in ["default", db.as_str()] {
            assert_denied_42501(
                exec_as(&server, user, database, "GRAPH LABEL 'bob' AS 'Person'").await,
                &format!("{user} GRAPH LABEL in {database}"),
            );
            assert_denied_42501(
                exec_as(&server, user, database, "GRAPH UNLABEL 'alice' AS 'Person'").await,
                &format!("{user} GRAPH UNLABEL in {database}"),
            );
        }
    }

    // User with Write permission (`readwrite`) succeeds.
    exec_as(&server, "gl_rw", &db, "GRAPH LABEL 'carol' AS 'Engineer'")
        .await
        .expect("readwrite GRAPH LABEL must succeed");
    exec_as(&server, "gl_rw", &db, "GRAPH UNLABEL 'carol' AS 'Engineer'")
        .await
        .expect("readwrite GRAPH UNLABEL must succeed");
}
