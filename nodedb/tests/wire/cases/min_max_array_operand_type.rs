// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for plan-time operand typing of `min`, `max`, and `ARRAY[...]`:
//! `coalesce(max(ts), '2024-02-02')` coerces the fallback literal to a
//! timestamp, and incompatible comparisons or function calls with `ARRAY[...]`
//! are refused.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn min_max_and_array_literal_operand_types() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION mm_typed (id TEXT PRIMARY KEY, g TEXT, ts TIMESTAMP) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create mm_typed");
    srv.exec(
        "INSERT INTO mm_typed (id, g, ts) VALUES \
         ('a', 'x', NULL), \
         ('b', 'y', TIMESTAMP '2024-01-15 12:30:00')",
    )
    .await
    .expect("insert mm_typed");

    let rows = srv
        .query_rows("SELECT g, coalesce(max(ts), '2024-02-02') FROM mm_typed GROUP BY g ORDER BY g")
        .await
        .expect("coalesce(max(ts), literal)");
    assert_eq!(
        rows,
        vec![
            vec!["x".to_string(), "2024-02-02 00:00:00".to_string()],
            vec!["y".to_string(), "2024-01-15 12:30:00".to_string()],
        ]
    );

    srv.expect_error("SELECT ARRAY[1, 2] = 1", "operator does not exist")
        .await;
    srv.expect_error("SELECT upper(ARRAY[1, 2])", "does not exist")
        .await;
}
