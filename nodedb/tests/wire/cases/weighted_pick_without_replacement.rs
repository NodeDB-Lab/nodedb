// SPDX-License-Identifier: BUSL-1.1

//! `WEIGHTED_PICK` without replacement must obey item weights across all
//! `count` ratios and never pick zero-weight items.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn weighted_pick_without_replacement_excludes_zero_weight_when_count_exceeds_half_n() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION pick_zero (id TEXT PRIMARY KEY, weight BIGINT) WITH (engine='kv')")
        .await
        .expect("create kv collection");
    server
        .exec("INSERT INTO pick_zero (id, weight) VALUES ('live', 1), ('z1', 0), ('z2', 0)")
        .await
        .expect("seed rows");

    let rows = server
        .query_rows(
            "SELECT * FROM WEIGHTED_PICK('pick_zero', weight => 'weight', count => 2, SEED => 'z')",
        )
        .await
        .expect("weighted_pick without replacement");
    let keys: Vec<&str> = rows.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(
        keys,
        vec!["live"],
        "count > n/2 must never pick zero-weight rows: {rows:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn weighted_pick_without_replacement_count_all_shuffles_with_weights() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION pick_full (id TEXT PRIMARY KEY, weight BIGINT) WITH (engine='kv')")
        .await
        .expect("create kv collection");
    server
        .exec(
            "INSERT INTO pick_full (id, weight) VALUES ('tiny', 1), ('big1', 1000000), ('big2', 1000000)",
        )
        .await
        .expect("seed rows");

    let mut tiny_last = 0u32;
    for i in 0..10 {
        let rows = server
            .query_rows(&format!(
                "SELECT * FROM WEIGHTED_PICK('pick_full', weight => 'weight', count => 3, SEED => 'full-{i}')"
            ))
            .await
            .expect("weighted_pick full");
        assert_eq!(rows.len(), 3);
        if rows[2][1] == "tiny" {
            tiny_last += 1;
        }
    }
    assert!(
        tiny_last >= 8,
        "count == n must order picks by weight instead of index order; tiny was last {tiny_last}/10 times"
    );
}
