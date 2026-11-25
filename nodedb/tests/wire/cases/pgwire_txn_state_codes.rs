// SPDX-License-Identifier: BUSL-1.1

//! Transaction-state refusals over pgwire carry the exact SQLSTATE and the
//! PostgreSQL message:
//!   - a statement in an aborted block → `25P02`;
//!   - a savepoint command outside a block → `25P01`, naming the command;
//!   - ROLLBACK TO an unknown savepoint → `3B001`.
//!
//! COMMIT of an aborted block rolls it back and commits nothing, as
//! PostgreSQL does.

use crate::harness::TestServer;

/// A read of a collection that does not exist, which aborts an open block.
const FAILING_SELECT: &str = "SELECT id FROM txn_state_missing";

fn assert_refusal(error: &tokio_postgres::Error, code: &str, message: &str) {
    let db_error = error.as_db_error().expect("server SQLSTATE");
    assert_eq!(db_error.code().code(), code, "{}", db_error.message());
    assert_eq!(db_error.message(), message);
}

const ABORTED: &str =
    "current transaction is aborted, commands ignored until end of transaction block";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aborted_block_refuses_statements_with_25p02() {
    let server = TestServer::start().await;
    server.client.simple_query("BEGIN").await.expect("begin");
    server
        .client
        .simple_query(FAILING_SELECT)
        .await
        .expect_err("a read of a missing collection must fail");

    for sql in ["SELECT 1", "BEGIN", "SAVEPOINT s1", "RELEASE SAVEPOINT s1"] {
        let refused = server
            .client
            .simple_query(sql)
            .await
            .expect_err("an aborted block must refuse the statement");
        assert_refusal(&refused, "25P02", ABORTED);
    }
    server
        .client
        .simple_query("ROLLBACK")
        .await
        .expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn savepoint_commands_outside_a_block_name_the_command() {
    let server = TestServer::start().await;
    for (sql, statement) in [
        ("SAVEPOINT s1", "SAVEPOINT"),
        ("RELEASE SAVEPOINT s1", "RELEASE SAVEPOINT"),
        ("ROLLBACK TO SAVEPOINT s1", "ROLLBACK TO SAVEPOINT"),
    ] {
        let refused = server
            .client
            .simple_query(sql)
            .await
            .expect_err("a savepoint command outside a block must fail");
        assert_refusal(
            &refused,
            "25P01",
            &format!("{statement} can only be used in transaction blocks"),
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_to_an_unknown_savepoint_gets_3b001() {
    let server = TestServer::start().await;
    server.client.simple_query("BEGIN").await.expect("begin");
    let refused = server
        .client
        .simple_query("ROLLBACK TO SAVEPOINT nope")
        .await
        .expect_err("ROLLBACK TO an unknown savepoint must fail");
    assert_refusal(&refused, "3B001", "savepoint \"nope\" does not exist");
    server
        .client
        .simple_query("ROLLBACK")
        .await
        .expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_of_an_aborted_block_rolls_it_back() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION txn_state_kv (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')")
        .await
        .expect("create collection");

    server.client.simple_query("BEGIN").await.expect("begin");
    server
        .client
        .simple_query("INSERT INTO txn_state_kv (key, n) VALUES ('a', 1)")
        .await
        .expect("staged insert");
    server
        .client
        .simple_query(FAILING_SELECT)
        .await
        .expect_err("a read of a missing collection must fail");
    server
        .client
        .simple_query("COMMIT")
        .await
        .expect("COMMIT of an aborted block rolls it back");

    // The block ended: a savepoint outside it is refused with 25P01.
    let outside = server
        .client
        .simple_query("SAVEPOINT s1")
        .await
        .expect_err("the block must be closed");
    assert_refusal(
        &outside,
        "25P01",
        "SAVEPOINT can only be used in transaction blocks",
    );
    let rows = server
        .query_text("SELECT n FROM txn_state_kv WHERE key = 'a'")
        .await
        .expect("read after commit");
    assert!(
        rows.is_empty(),
        "an aborted block commits nothing: {rows:?}"
    );
}
