// SPDX-License-Identifier: BUSL-1.1

//! Concurrent role changes on one user keep each other. A `GRANT ROLE r1`
//! and a `REVOKE ROLE r2` that overlap leave the user holding `r1` and not
//! `r2`. A statement that fails with the retryable `40001` runs again. Any
//! other error fails the test.

use std::sync::Arc;

use tokio::sync::Barrier;

use crate::harness::TestServer;

const ROUNDS: usize = 20;
const ATTEMPTS: usize = 5;

/// Run `sql` until it succeeds. Only a retryable serialization error runs it
/// again, and only `ATTEMPTS` times.
async fn exec_retrying(client: &tokio_postgres::Client, sql: &str) {
    for _ in 0..ATTEMPTS {
        match client.simple_query(sql).await {
            Ok(_) => return,
            Err(e) if e.code().is_some_and(|code| code.code() == "40001") => {}
            Err(e) => panic!("`{sql}` refused with a non-retryable error: {e}"),
        }
    }
    panic!("`{sql}` stayed retryable for {ATTEMPTS} attempts");
}

async fn roles_of(server: &TestServer, username: &str) -> Vec<String> {
    let rows = server
        .query_named_rows("SHOW USERS")
        .await
        .expect("SHOW USERS");
    let row = rows
        .iter()
        .find(|row| row.get("username").map(String::as_str) == Some(username))
        .unwrap_or_else(|| panic!("SHOW USERS has no row for the user asked about: {rows:?}"));
    let mut roles: Vec<String> = row
        .get("roles")
        .map(|roles| roles.split(", ").map(str::to_string).collect())
        .unwrap_or_default();
    roles.sort();
    roles
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_grant_and_revoke_keep_both_changes() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE ROLE r1",
        "CREATE ROLE r2",
        "CREATE USER u WITH PASSWORD 'Pw1Pw1Pw1!' ROLE r2",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let (grant_client, grant_handle) = server
        .connect_as("nodedb", "nodedb")
        .await
        .expect("grant connection");
    let (revoke_client, revoke_handle) = server
        .connect_as("nodedb", "nodedb")
        .await
        .expect("revoke connection");
    let grant_client = Arc::new(grant_client);
    let revoke_client = Arc::new(revoke_client);

    for round in 0..ROUNDS {
        let _ = server.exec("REVOKE ROLE r1 FROM u").await;
        let _ = server.exec("GRANT ROLE r2 TO u").await;

        let barrier = Arc::new(Barrier::new(2));
        let grant = {
            let client = Arc::clone(&grant_client);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                exec_retrying(&client, "GRANT ROLE r1 TO u").await;
            })
        };
        let revoke = {
            let client = Arc::clone(&revoke_client);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                exec_retrying(&client, "REVOKE ROLE r2 FROM u").await;
            })
        };
        grant.await.expect("grant task panicked");
        revoke.await.expect("revoke task panicked");

        assert_eq!(
            roles_of(&server, "u").await,
            vec!["r1".to_string()],
            "round {round}: u holds r1 and not r2"
        );
    }

    grant_handle.abort();
    revoke_handle.abort();
}
