// SPDX-License-Identifier: BUSL-1.1

//! `WEIGHTED_PICK` requires a key-value collection rather than returning 0 rows
//! when run on a document or columnar collection.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn weighted_pick_refuses_non_kv_and_missing_collections() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION wp_doc")
        .await
        .expect("create doc collection");
    server
        .exec("INSERT INTO wp_doc { id: 'a', drop_rate: 10 }")
        .await
        .expect("seed doc");

    server
        .expect_error(
            "SELECT * FROM WEIGHTED_PICK('wp_doc', weight => 'drop_rate', count => 1)",
            "0A000",
        )
        .await;

    server
        .expect_error(
            "SELECT * FROM WEIGHTED_PICK('no_such_kv', weight => 'drop_rate', count => 1)",
            "42P01",
        )
        .await;
}
