// SPDX-License-Identifier: BUSL-1.1

//! `DELETE` on a columnar collection whose primary key spans two columns
//! removes exactly the rows it matches.
//!
//! A composite key binds each row by every key column, so a delete names
//! each matched row by all of them.
//!
//! The server flushes the memtable once it holds two rows, so each delete
//! matches rows in flushed segments and in the memtable.

use crate::harness::TestServer;
use tokio_postgres::SimpleQueryMessage;

/// The flush threshold every test here starts the server with.
const FLUSH_THRESHOLD: usize = 2;

/// Rows `(eu,1) (us,1) (eu,2) (us,2)` are flushed. `(eu,3)` is in the
/// memtable.
async fn seed(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {name} (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
             WITH (engine='columnar')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {name}: {e}"));
    server
        .exec(&format!(
            "INSERT INTO {name} (region, id, x) VALUES \
             ('eu', 1, 10), ('us', 1, 11), ('eu', 2, 20), ('us', 2, 21)"
        ))
        .await
        .unwrap_or_else(|e| panic!("seed flushed rows of {name}: {e}"));
    server
        .exec(&format!(
            "INSERT INTO {name} (region, id, x) VALUES ('eu', 3, 30)"
        ))
        .await
        .unwrap_or_else(|e| panic!("seed memtable row of {name}: {e}"));
}

/// The row count `sql` reports in its command tag.
async fn affected(server: &TestServer, sql: &str) -> u64 {
    let messages = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    messages
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{sql} reported no command tag"))
}

/// `region`, `id` and `x` of every row joined by tabs, in key order.
async fn rows(server: &TestServer, name: &str) -> Vec<String> {
    server
        .query_text_joined(&format!(
            "SELECT region, id, x FROM {name} ORDER BY region, id"
        ))
        .await
        .unwrap_or_else(|e| panic!("select {name}: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_by_the_full_composite_key_removes_that_row() {
    let server = TestServer::start_with_columnar_flush_threshold(FLUSH_THRESHOLD).await;
    seed(&server, "cck_full").await;

    let flushed = affected(
        &server,
        "DELETE FROM cck_full WHERE region = 'us' AND id = 1",
    )
    .await;
    assert_eq!(flushed, 1, "the flushed row (us,1)");
    let memtable = affected(
        &server,
        "DELETE FROM cck_full WHERE region = 'eu' AND id = 3",
    )
    .await;
    assert_eq!(memtable, 1, "the memtable row (eu,3)");

    assert_eq!(
        rows(&server, "cck_full").await,
        vec!["eu\t1\t10", "eu\t2\t20", "us\t2\t21"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_by_one_key_column_removes_every_row_it_matches() {
    let server = TestServer::start_with_columnar_flush_threshold(FLUSH_THRESHOLD).await;
    seed(&server, "cck_part").await;

    let count = affected(&server, "DELETE FROM cck_part WHERE id = 1").await;
    assert_eq!(count, 2, "(eu,1) and (us,1) share id 1");

    assert_eq!(
        rows(&server, "cck_part").await,
        vec!["eu\t2\t20", "eu\t3\t30", "us\t2\t21"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_composite_key_delete_in_a_transaction_commits() {
    let server = TestServer::start_with_columnar_flush_threshold(FLUSH_THRESHOLD).await;
    seed(&server, "cck_txn").await;

    server.exec("BEGIN").await.expect("begin");
    let count = affected(&server, "DELETE FROM cck_txn WHERE region = 'eu'").await;
    assert_eq!(
        count, 3,
        "(eu,1) and (eu,2) are flushed, (eu,3) is in the memtable"
    );
    server.exec("COMMIT").await.expect("commit");

    assert_eq!(
        rows(&server, "cck_txn").await,
        vec!["us\t1\t11", "us\t2\t21"]
    );
}
