// SPDX-License-Identifier: BUSL-1.1

//! A KV scan answers `ORDER BY`, `LIMIT`, `OFFSET`, `DISTINCT` and `WHERE`
//! over the whole collection, on a server with several Data Plane cores.
//!
//! The engine returns rows in hash-slot order. Each value below is a
//! permutation of the key order, so a cut taken before the sort or the
//! filter returns the wrong rows.

use crate::harness::TestServer;

const ROWS: usize = 200;
const CORES: usize = 4;

/// The value stored under key `i`: a permutation of `0..ROWS`.
fn value_of(i: usize) -> usize {
    (i * 37) % ROWS
}

fn key_of(i: usize) -> String {
    format!("k{i:03}")
}

async fn seeded(collection: &str) -> TestServer {
    let server = TestServer::start_multicores(CORES).await;
    server
        .exec(&format!(
            "CREATE COLLECTION {collection} (key STRING PRIMARY KEY, v INT, g INT) \
             WITH (engine='kv')"
        ))
        .await
        .expect("create kv collection");
    let tuples: Vec<String> = (0..ROWS)
        .map(|i| format!("('{}', {}, {})", key_of(i), value_of(i), i % 4))
        .collect();
    server
        .exec(&format!(
            "INSERT INTO {collection} (key, v, g) VALUES {}",
            tuples.join(", ")
        ))
        .await
        .expect("insert rows");
    server
}

/// The keys whose values are `values`, in that order.
fn keys_for_values(values: &[usize]) -> Vec<String> {
    values
        .iter()
        .map(|&v| {
            let i = (0..ROWS)
                .find(|&i| value_of(i) == v)
                .expect("every value has a key");
            key_of(i)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_value_desc_limit_returns_the_true_top_rows_in_order() {
    let server = seeded("kv_top").await;
    let rows = server
        .query_rows("SELECT key, v FROM kv_top ORDER BY v DESC LIMIT 3")
        .await
        .expect("ordered scan");
    let got: Vec<(String, String)> = rows.iter().map(|r| (r[0].clone(), r[1].clone())).collect();
    let want_values = [ROWS - 1, ROWS - 2, ROWS - 3];
    let want: Vec<(String, String)> = keys_for_values(&want_values)
        .into_iter()
        .zip(want_values.iter().map(usize::to_string))
        .collect();
    assert_eq!(
        got, want,
        "ORDER BY v DESC LIMIT 3 must return the top three"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_key_limit_returns_the_first_keys() {
    let server = seeded("kv_first").await;
    let rows = server
        .query_rows("SELECT key FROM kv_first ORDER BY key LIMIT 5")
        .await
        .expect("ordered scan");
    let got: Vec<String> = rows.iter().map(|r| r[0].clone()).collect();
    let want: Vec<String> = (0..5).map(key_of).collect();
    assert_eq!(got, want, "ORDER BY key LIMIT 5 must return the first five");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limit_without_order_returns_n_distinct_stored_rows() {
    let server = seeded("kv_plain").await;
    let rows = server
        .query_rows("SELECT key FROM kv_plain LIMIT 7")
        .await
        .expect("plain scan");
    let mut got: Vec<String> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(got.len(), 7, "LIMIT 7 must return seven rows: {got:?}");
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 7, "LIMIT 7 must return seven distinct keys");
    let stored: Vec<String> = (0..ROWS).map(key_of).collect();
    assert!(got.iter().all(|k| stored.contains(k)), "{got:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filtered_limit_counts_matching_rows() {
    let server = seeded("kv_filtered").await;
    let rows = server
        .query_rows("SELECT v FROM kv_filtered WHERE v >= 190 LIMIT 5")
        .await
        .expect("filtered scan");
    assert_eq!(rows.len(), 5, "five rows match, so LIMIT 5 returns five");
    for row in &rows {
        let v: usize = row[0].parse().expect("integer value");
        assert!(v >= 190, "row {v} fails the filter");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_limit_offset_skips_the_sorted_rows() {
    let server = seeded("kv_offset").await;
    let rows = server
        .query_rows("SELECT v FROM kv_offset ORDER BY v LIMIT 3 OFFSET 2")
        .await
        .expect("offset scan");
    let got: Vec<String> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        got,
        vec!["2", "3", "4"],
        "OFFSET 2 skips the two lowest values"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_dedupes_the_projected_column() {
    let server = seeded("kv_distinct").await;
    let rows = server
        .query_rows("SELECT DISTINCT g FROM kv_distinct ORDER BY g")
        .await
        .expect("distinct scan");
    let got: Vec<String> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        got,
        vec!["0", "1", "2", "3"],
        "DISTINCT g returns each group once"
    );
}
