// SPDX-License-Identifier: BUSL-1.1

//! One database holds a name. Of several concurrent `CREATE DATABASE` calls
//! for one name, exactly one succeeds and the rest fail with SQLSTATE
//! `42P04`. A rename onto a taken name fails with `42P04`. A transaction that
//! creates one name twice never commits both, and the name is listed at most
//! once.

use std::sync::Arc;

use tokio::sync::Barrier;

use crate::harness::TestServer;

const CONNECTIONS: usize = 8;

fn sqlstate(error: &tokio_postgres::Error) -> String {
    error
        .as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| format!("{error:?}"))
}

/// How many `SHOW DATABASES` rows carry `name`.
async fn listed(server: &TestServer, name: &str) -> usize {
    server
        .query_named_rows("SHOW DATABASES")
        .await
        .expect("SHOW DATABASES")
        .iter()
        .filter(|row| row.get("name").map(String::as_str) == Some(name))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_create_database_has_one_winner() {
    let server = TestServer::start().await;
    let barrier = Arc::new(Barrier::new(CONNECTIONS));

    let mut workers = Vec::new();
    for _ in 0..CONNECTIONS {
        let (client, handle) = server
            .connect_as("nodedb", "nodedb")
            .await
            .expect("extra connection");
        let barrier = Arc::clone(&barrier);
        workers.push(tokio::spawn(async move {
            barrier.wait().await;
            let outcome = client.simple_query("CREATE DATABASE dup0").await;
            handle.abort();
            outcome.map(|_| ()).map_err(|e| sqlstate(&e))
        }));
    }

    let mut winners = 0;
    for worker in workers {
        match worker.await.expect("CREATE DATABASE worker panicked") {
            Ok(()) => winners += 1,
            Err(code) => assert_eq!(code, "42P04", "a losing CREATE DATABASE"),
        }
    }
    assert_eq!(winners, 1, "exactly one CREATE DATABASE succeeds");
    assert_eq!(listed(&server, "dup0").await, 1, "dup0 is listed once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_onto_a_taken_database_name_fails() {
    let server = TestServer::start().await;
    for sql in ["CREATE DATABASE ren_a", "CREATE DATABASE ren_b"] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    server
        .expect_error("ALTER DATABASE ren_a RENAME TO ren_b", "SQLSTATE 42P04")
        .await;
    assert_eq!(listed(&server, "ren_a").await, 1, "ren_a keeps its name");
    assert_eq!(listed(&server, "ren_b").await, 1, "ren_b is listed once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_creating_one_name_twice_does_not_commit_both() {
    let server = TestServer::start().await;

    let mut refused = false;
    for sql in [
        "BEGIN",
        "CREATE DATABASE tx_dup",
        "CREATE DATABASE tx_dup",
        "COMMIT",
    ] {
        if server.exec(sql).await.is_err() {
            refused = true;
        }
    }
    let _ = server.exec("ROLLBACK").await;

    assert!(
        refused,
        "the second CREATE or the COMMIT must report an error"
    );
    assert!(
        listed(&server, "tx_dup").await <= 1,
        "tx_dup is listed at most once"
    );
}
