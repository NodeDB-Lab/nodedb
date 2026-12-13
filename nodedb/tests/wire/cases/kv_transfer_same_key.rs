// SPDX-License-Identifier: BUSL-1.1

//! `TRANSFER` from a key to itself is refused and changes nothing.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_onto_the_same_key_is_refused() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION self_wallet (key TEXT PRIMARY KEY, balance INT) WITH (engine='kv')",
        "INSERT INTO self_wallet (key, balance) VALUES ('alice', 100)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let error = server
        .exec("SELECT TRANSFER('self_wallet', 'alice', 'alice', 'balance', 50)")
        .await
        .expect_err("a transfer onto the same key must be refused");
    assert!(error.contains("22023"), "{error}");

    let rows = server
        .query_rows("SELECT balance FROM self_wallet WHERE key = 'alice'")
        .await
        .expect("read the balance");
    assert_eq!(rows, [["100"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_onto_the_same_key_in_a_block_is_refused() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION self_block (key TEXT PRIMARY KEY, balance INT) WITH (engine='kv')",
        "INSERT INTO self_block (key, balance) VALUES ('bob', 100)",
        "BEGIN",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let error = server
        .exec("SELECT TRANSFER('self_block', 'bob', 'bob', 'balance', 50)")
        .await
        .expect_err("a block must refuse a transfer onto the same key");
    assert!(error.contains("22023"), "{error}");
    server.exec("ROLLBACK").await.expect("roll the block back");

    let rows = server
        .query_rows("SELECT balance FROM self_block WHERE key = 'bob'")
        .await
        .expect("read the balance");
    assert_eq!(rows, [["100"]]);
}
