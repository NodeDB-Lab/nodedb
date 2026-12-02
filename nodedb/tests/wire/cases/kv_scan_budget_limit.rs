// SPDX-License-Identifier: BUSL-1.1

//! A KV scan with no sort stops at `LIMIT` matching rows, so a filtered
//! `LIMIT` over a collection far larger than the scan memory budget answers.
//!
//! Each core holds about 22 KiB of rows against a 2 KiB budget. A read of the
//! whole collection on any core is over the budget. A sorted scan still reads
//! every matching row, so a sort over more matching rows than the budget
//! holds is `ResourcesExhausted`: that is the documented limit.

use crate::harness::TestServer;

const ROWS: usize = 400;
const CORES: usize = 4;
const BUDGET_BYTES: usize = 2048;
const PAD_CHARS: usize = 200;

/// The value stored under key `i`: a permutation of `0..ROWS`.
fn value_of(i: usize) -> usize {
    (i * 37) % ROWS
}

async fn seeded(collection: &str) -> TestServer {
    let server = TestServer::start_multicores_with_max_scan_result_bytes(CORES, BUDGET_BYTES).await;
    server
        .exec(&format!(
            "CREATE COLLECTION {collection} (key STRING PRIMARY KEY, v INT, pad STRING) \
             WITH (engine='kv')"
        ))
        .await
        .expect("create kv collection");
    let pad = "p".repeat(PAD_CHARS);
    let tuples: Vec<String> = (0..ROWS)
        .map(|i| format!("('k{i:04}', {}, '{pad}')", value_of(i)))
        .collect();
    server
        .exec(&format!(
            "INSERT INTO {collection} (key, v, pad) VALUES {}",
            tuples.join(", ")
        ))
        .await
        .expect("insert rows");
    server
}

/// The `v` column of every row `sql` answers, sorted.
async fn sorted_values(server: &TestServer, sql: &str) -> Vec<usize> {
    let rows = server.query_rows(sql).await.expect("scan answers");
    let mut values: Vec<usize> = rows
        .iter()
        .map(|r| r[0].parse().expect("integer value"))
        .collect();
    values.sort_unstable();
    values
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filtered_limit_over_the_budget_returns_the_matching_rows() {
    let server = seeded("kv_budget_filtered").await;
    let values = sorted_values(
        &server,
        "SELECT v FROM kv_budget_filtered WHERE v >= 395 LIMIT 5",
    )
    .await;
    assert_eq!(values, vec![395, 396, 397, 398, 399]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfiltered_limit_over_the_budget_returns_limit_rows() {
    let server = seeded("kv_budget_plain").await;
    let mut values = sorted_values(&server, "SELECT v FROM kv_budget_plain LIMIT 5").await;
    assert_eq!(values.len(), 5, "LIMIT 5 returns five rows: {values:?}");
    values.dedup();
    assert_eq!(values.len(), 5, "five distinct rows");
    assert!(values.iter().all(|v| *v < ROWS), "{values:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_filtered_scan_over_the_budget_is_resources_exhausted() {
    let server = seeded("kv_budget_sorted").await;
    server
        .expect_error(
            "SELECT v FROM kv_budget_sorted WHERE v >= 0 ORDER BY v LIMIT 5",
            "scan memory budget",
        )
        .await;
}

/// A staged delete hides matching base rows inside the read, so they never
/// count toward `LIMIT`. A staged insert the base read never visits is still
/// found.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filtered_limit_in_a_transaction_counts_only_rows_the_transaction_sees() {
    let server = seeded("kv_budget_txn").await;
    server.exec("BEGIN").await.expect("begin");
    server
        .exec("DELETE FROM kv_budget_txn WHERE v >= 395")
        .await
        .expect("staged delete");

    // Ten rows match in base, five of them are deleted in this transaction.
    let values = sorted_values(
        &server,
        "SELECT v FROM kv_budget_txn WHERE v >= 390 LIMIT 5",
    )
    .await;
    assert_eq!(values, vec![390, 391, 392, 393, 394]);

    server
        .exec("INSERT INTO kv_budget_txn (key, v, pad) VALUES ('staged', 1000, 'x')")
        .await
        .expect("staged insert");
    let values = sorted_values(
        &server,
        "SELECT v FROM kv_budget_txn WHERE v >= 1000 LIMIT 5",
    )
    .await;
    assert_eq!(values, vec![1000]);

    server.exec("ROLLBACK").await.expect("rollback");
}
