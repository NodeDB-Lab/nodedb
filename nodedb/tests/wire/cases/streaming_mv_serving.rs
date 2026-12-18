// SPDX-License-Identifier: BUSL-1.1

//! Wire-level tests for `SELECT` from a streaming materialized view.

use std::time::Duration;

use crate::harness::TestServer;

#[tokio::test]
async fn select_from_streaming_mv_and_drop_returns_42p01() {
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION smv_orders (id INT PRIMARY KEY, region TEXT, amount INT)")
        .await
        .expect("create collection");
    srv.exec("CREATE CHANGE STREAM smv_orders_stream ON smv_orders")
        .await
        .expect("create change stream");
    srv.exec(
        "CREATE MATERIALIZED VIEW smv_region_totals STREAMING AS \
         SELECT region, COUNT(*) AS cnt, SUM(amount) AS total_amount \
         FROM smv_orders_stream GROUP BY region",
    )
    .await
    .expect("create streaming mv");

    srv.exec("INSERT INTO smv_orders (id, region, amount) VALUES (1, 'us', 10)")
        .await
        .expect("insert 1");
    srv.exec("INSERT INTO smv_orders (id, region, amount) VALUES (2, 'us', 20)")
        .await
        .expect("insert 2");
    srv.exec("INSERT INTO smv_orders (id, region, amount) VALUES (3, 'eu', 5)")
        .await
        .expect("insert 3");

    // Wait briefly for the event plane to process the change stream events.
    let mut rows = Vec::new();
    for _ in 0..40 {
        rows = srv
            .query_rows(
                "SELECT region, cnt, total_amount, finalized \
                 FROM smv_region_totals ORDER BY region",
            )
            .await
            .expect("select from streaming mv");
        if rows.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(rows.len(), 2, "expected 2 grouped rows, got {rows:?}");
    assert_eq!(rows[0][0], "eu");
    assert_eq!(rows[0][1], "1");
    assert_eq!(rows[0][2], "5");
    assert_eq!(rows[1][0], "us");
    assert_eq!(rows[1][1], "2");
    assert_eq!(rows[1][2], "30");

    // WHERE + LIMIT
    let filtered = srv
        .query_rows("SELECT region, cnt FROM smv_region_totals WHERE region = 'us' LIMIT 1")
        .await
        .expect("select with where/limit");
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0][0], "us");
    assert_eq!(filtered[0][1], "2");

    // DROP MATERIALIZED VIEW -> subsequent SELECT returns 42P01
    srv.exec("DROP MATERIALIZED VIEW smv_region_totals")
        .await
        .expect("drop streaming mv");

    let err = srv
        .query_rows("SELECT * FROM smv_region_totals")
        .await
        .expect_err("select after drop must fail");
    assert!(
        err.contains("42P01") || err.to_lowercase().contains("does not exist"),
        "expected 42P01 / does not exist, got: {err}"
    );
}
