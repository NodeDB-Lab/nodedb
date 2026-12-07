// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `SHOW SESSIONS` filter and `LIMIT` application.

use std::collections::HashSet;

use crate::harness::TestServer;

const PW: &str = "Strong-Password-123!";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn db_error_code(err: &tokio_postgres::Error) -> String {
    err.as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_else(|| panic!("expected DbError, got: {err:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn show_sessions_applies_database_tenant_user_where_and_limit_filters() {
    let server = TestServer::start().await;
    exec(&server, "CREATE TENANT acme ID 2").await;
    exec(&server, "CREATE TENANT beta ID 3").await;
    exec(&server, "CREATE DATABASE db_one").await;
    exec(&server, "CREATE DATABASE db_two").await;
    exec(
        &server,
        &format!("CREATE USER alice WITH PASSWORD '{PW}' ROLE readwrite TENANT 2"),
    )
    .await;
    exec(
        &server,
        &format!("CREATE USER bob WITH PASSWORD '{PW}' ROLE readwrite TENANT 3"),
    )
    .await;
    exec(&server, "GRANT ALL ON DATABASE db_one TO alice").await;
    exec(&server, "GRANT ALL ON DATABASE db_two TO alice").await;
    exec(&server, "GRANT ALL ON DATABASE db_one TO bob").await;

    let (c_alice_1, h_a1) = server
        .connect_as_database("alice", PW, "db_one")
        .await
        .expect("connect alice db_one");
    let (c_alice_2, h_a2) = server
        .connect_as_database("alice", PW, "db_two")
        .await
        .expect("connect alice db_two");
    let (c_bob, h_bob) = server
        .connect_as_database("bob", PW, "db_one")
        .await
        .expect("connect bob db_one");

    for c in [&c_alice_1, &c_alice_2, &c_bob] {
        c.simple_query("SELECT 1").await.expect("warm session");
    }

    let all_rows = server
        .query_named_rows("SHOW SESSIONS")
        .await
        .expect("unfiltered SHOW SESSIONS");
    let db_one_users: HashSet<String> = server
        .query_named_rows("SHOW SESSIONS IN DATABASE db_one")
        .await
        .expect("IN DATABASE db_one")
        .into_iter()
        .map(|r| r.get("db_user").cloned().unwrap_or_default())
        .collect();
    assert_eq!(
        db_one_users,
        HashSet::from(["alice".to_string(), "bob".to_string()]),
        "all sessions: {all_rows:?}"
    );

    let db_two_rows = server
        .query_named_rows("SHOW SESSIONS FOR DATABASE db_two")
        .await
        .expect("FOR DATABASE db_two");
    assert_eq!(db_two_rows.len(), 1, "{db_two_rows:?}");
    assert_eq!(
        db_two_rows[0].get("db_user").map(String::as_str),
        Some("alice")
    );
    let db_two_id = db_two_rows[0]
        .get("current_database")
        .cloned()
        .expect("current_database");

    let acme_rows = server
        .query_named_rows("SHOW SESSIONS IN TENANT acme")
        .await
        .expect("IN TENANT acme");
    assert_eq!(acme_rows.len(), 2, "{acme_rows:?}");
    assert!(
        acme_rows
            .iter()
            .all(|r| r.get("db_user").map(String::as_str) == Some("alice"))
    );

    let tenant_2_rows = server
        .query_named_rows("SHOW SESSIONS FOR TENANT 2")
        .await
        .expect("FOR TENANT 2");
    assert_eq!(tenant_2_rows.len(), 2, "{tenant_2_rows:?}");

    let beta_rows = server
        .query_named_rows("SHOW SESSIONS IN TENANT beta")
        .await
        .expect("IN TENANT beta");
    assert_eq!(beta_rows.len(), 1, "{beta_rows:?}");
    assert_eq!(beta_rows[0].get("db_user").map(String::as_str), Some("bob"));
    let bob_uid = beta_rows[0].get("user_id").cloned().expect("bob user_id");

    let alice_user_rows = server
        .query_named_rows("SHOW SESSIONS FOR USER alice")
        .await
        .expect("FOR USER alice");
    assert_eq!(alice_user_rows.len(), 2, "{alice_user_rows:?}");

    let bob_uid_rows = server
        .query_named_rows(&format!("SHOW SESSIONS FOR USER {bob_uid}"))
        .await
        .expect("FOR USER <uid>");
    assert_eq!(bob_uid_rows.len(), 1, "{bob_uid_rows:?}");
    assert_eq!(
        bob_uid_rows[0].get("db_user").map(String::as_str),
        Some("bob")
    );

    let combined_rows = server
        .query_named_rows("SHOW SESSIONS IN DATABASE db_one FOR USER alice")
        .await
        .expect("combined IN DATABASE + FOR USER");
    assert_eq!(combined_rows.len(), 1, "{combined_rows:?}");
    assert_eq!(
        combined_rows[0].get("db_user").map(String::as_str),
        Some("alice")
    );
    assert_ne!(
        combined_rows[0].get("current_database").map(String::as_str),
        Some(db_two_id.as_str())
    );

    let where_uid = server
        .query_named_rows(&format!("SHOW SESSIONS WHERE user_id = {bob_uid}"))
        .await
        .expect("WHERE user_id");
    assert_eq!(where_uid.len(), 1, "{where_uid:?}");
    assert_eq!(where_uid[0].get("db_user").map(String::as_str), Some("bob"));

    let where_bool = server
        .query_named_rows(
            "SHOW SESSIONS WHERE (db_user = 'alice' AND database = 'db_two') OR user = 'bob'",
        )
        .await
        .expect("WHERE boolean expression");
    assert_eq!(where_bool.len(), 2, "{where_bool:?}");

    let where_limit = server
        .query_named_rows(
            "SHOW SESSIONS WHERE protocol = 'pgwire' AND current_database = 'db_one' LIMIT 1",
        )
        .await
        .expect("WHERE with LIMIT");
    assert_eq!(where_limit.len(), 1, "{where_limit:?}");

    let where_tenant_like = server
        .query_named_rows("SHOW SESSIONS WHERE tenant = 'acme' AND db_user LIKE 'al%'")
        .await
        .expect("WHERE tenant + LIKE");
    assert_eq!(where_tenant_like.len(), 2, "{where_tenant_like:?}");

    // Non-superuser refusal takes precedence over filter resolution (no enumeration oracle).
    let non_su_err = c_alice_1
        .simple_query("SHOW SESSIONS IN DATABASE db_one")
        .await
        .expect_err("non-superuser SHOW SESSIONS must fail");
    assert_eq!(db_error_code(&non_su_err), "42501");

    // Validation errors for unknown targets, unknown column, bad syntax, invalid LIMIT.
    for (sql, expected_code) in [
        ("SHOW SESSIONS IN DATABASE no_such_db", "3D000"),
        ("SHOW SESSIONS IN TENANT no_such_tenant", "42704"),
        ("SHOW SESSIONS WHERE unknown_col = 1", "42703"),
        ("SHOW SESSIONS BOGUS", "42601"),
        ("SHOW SESSIONS LIMIT -1", "2201W"),
    ] {
        let err = server
            .client
            .simple_query(sql)
            .await
            .expect_err(&format!("expected {expected_code} for {sql}"));
        assert_eq!(db_error_code(&err), expected_code, "sql: {sql}");
    }

    drop(c_alice_1);
    drop(c_alice_2);
    drop(c_bob);
    h_a1.abort();
    h_a2.abort();
    h_bob.abort();
}
