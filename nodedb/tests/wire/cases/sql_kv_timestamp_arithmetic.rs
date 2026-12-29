// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying KV `TIMESTAMP` and `TIMESTAMPTZ` columns store typed
//! instants so interval arithmetic and timestamp subtraction evaluate cleanly.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_timestamp_columns_support_interval_and_diff_arithmetic() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION kv_ts_arith (id TEXT PRIMARY KEY, x TIMESTAMP) WITH (engine='kv')")
        .await
        .expect("create kv collection");
    srv.exec(
        "INSERT INTO kv_ts_arith (id, x) VALUES \
         ('a', TIMESTAMP '2024-01-01 00:00:00'), \
         ('b', TIMESTAMP '2024-01-01 02:00:00')",
    )
    .await
    .expect("insert timestamps");

    let shifted = srv
        .query_text_joined(
            "SELECT id, x + INTERVAL '1 hour' AS plus1h FROM kv_ts_arith ORDER BY id",
        )
        .await
        .expect("timestamp + interval");
    assert_eq!(shifted.len(), 2);
    assert!(
        shifted[0].starts_with("a\t2024-01-01") && shifted[0].contains("01:00:00"),
        "expected a shifted to 01:00:00, got: {}",
        shifted[0]
    );
    assert!(
        shifted[1].starts_with("b\t2024-01-01") && shifted[1].contains("03:00:00"),
        "expected b shifted to 03:00:00, got: {}",
        shifted[1]
    );

    let span = srv
        .query_text("SELECT max(x) - min(x) FROM kv_ts_arith")
        .await
        .expect("max(x) - min(x)");
    assert_eq!(span.len(), 1);
    assert!(
        !span[0].is_empty(),
        "expected non-NULL 2-hour duration from max(x) - min(x), got empty/NULL"
    );
}
