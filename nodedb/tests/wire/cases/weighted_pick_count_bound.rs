// SPDX-License-Identifier: BUSL-1.1

//! `WEIGHTED_PICK` must reject oversized or zero `count` arguments before
//! scanning or sampling, across pgwire and HTTP transports.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn weighted_pick_rejects_a_count_out_of_range() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION wp_bound (id STRING PRIMARY KEY, w INT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO wp_bound { id: 'a', w: 10 }, { id: 'b', w: 20 }")
        .await
        .unwrap();

    server
        .expect_error(
            "SELECT * FROM WEIGHTED_PICK('wp_bound', weight => 'w', count => 0, WITH REPLACEMENT)",
            "22023",
        )
        .await;

    server
        .expect_error(
            "SELECT * FROM WEIGHTED_PICK('wp_bound', weight => 'w', count => 100001, WITH REPLACEMENT)",
            "22023",
        )
        .await;

    server
        .expect_error(
            "SELECT * FROM WEIGHTED_PICK('wp_bound', weight => 'w', count => 100000000000, WITH REPLACEMENT)",
            "22023",
        )
        .await;

    let http_err = server
        .http_query("SELECT * FROM WEIGHTED_PICK('wp_bound', weight => 'w', count => 100000000000, WITH REPLACEMENT)")
        .await
        .expect_err("HTTP transport must also reject oversized WEIGHTED_PICK count");
    assert!(
        http_err.contains("22023"),
        "unexpected HTTP error: {http_err}"
    );

    let rows = server
        .query_rows(
            "SELECT * FROM WEIGHTED_PICK('wp_bound', weight => 'w', count => 3, SEED => 's13v4', WITH REPLACEMENT)",
        )
        .await
        .expect("bounded WEIGHTED_PICK must succeed");
    assert_eq!(rows.len(), 3);

    // Without replacement the pool bounds the answer, whatever the count.
    let rows = server
        .query_rows("SELECT * FROM WEIGHTED_PICK('wp_bound', weight => 'w', count => 100000000000)")
        .await
        .expect("a pick without replacement");
    assert_eq!(rows.len(), 2);
}
