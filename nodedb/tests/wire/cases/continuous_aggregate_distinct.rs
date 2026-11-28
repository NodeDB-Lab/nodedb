// SPDX-License-Identifier: BUSL-1.1

//! `count_distinct` and `topk` of a continuous aggregate count text cells as
//! they count numeric ones, and a distinct count over no value is 0.

use crate::harness::TestServer;

/// A memtable budget of one byte flushes every ingest to a partition, so
/// `REFRESH` folds flushed partitions.
const FLUSH_EVERY_INGEST: usize = 1;

/// One hour of rows: hosts `h1`, `h2` in `eu` and `h3` in `us`, CPU values
/// 1, 2 and 3. `mem_usage` is NULL in every row.
async fn refreshed_view(view: &str, aggregates: &str, group_by: &str) -> TestServer {
    let srv = TestServer::start_with_timeseries_memtable_budget(FLUSH_EVERY_INGEST).await;
    let source = format!("{view}_src");
    srv.exec(&format!(
        "CREATE COLLECTION {source} (ts TIMESTAMP TIME_KEY, host VARCHAR, region VARCHAR, \
         cpu_usage FLOAT, mem_usage FLOAT) WITH (engine='timeseries')"
    ))
    .await
    .unwrap_or_else(|e| panic!("create {source}: {e}"));
    srv.exec(&format!(
        "CREATE CONTINUOUS AGGREGATE {view} ON {source} BUCKET '1h' \
         AGGREGATE {aggregates}{group_by} WITH (refresh_policy = 'manual')"
    ))
    .await
    .unwrap_or_else(|e| panic!("create {view}: {e}"));
    for (minute, host, region, cpu) in [
        (0, "h1", "eu", 1.0),
        (10, "h2", "eu", 1.0),
        (20, "h1", "eu", 2.0),
        (30, "h3", "us", 3.0),
    ] {
        srv.exec(&format!(
            "INSERT INTO {source} (ts, host, region, cpu_usage) \
             VALUES ('2026-01-01 00:{minute:02}:00', '{host}', '{region}', {cpu})"
        ))
        .await
        .unwrap_or_else(|e| panic!("insert minute {minute}: {e}"));
    }
    srv.exec(&format!("REFRESH CONTINUOUS AGGREGATE {view}"))
        .await
        .unwrap_or_else(|e| panic!("refresh {view}: {e}"));
    srv
}

async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("`{sql}`: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_count_and_topk_of_a_text_column() {
    let srv = refreshed_view(
        "cagg_distinct_text",
        "count_distinct(host) AS hosts, approx_count_distinct(region) AS regions, \
         topk(host, 5) AS top",
        "",
    )
    .await;
    assert_eq!(
        rows(&srv, "SELECT hosts, regions, top FROM cagg_distinct_text").await,
        [["3", "2", "3"]],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_count_of_a_text_column_per_group() {
    let srv = refreshed_view(
        "cagg_distinct_group",
        "count_distinct(host) AS hosts",
        " GROUP BY region",
    )
    .await;
    assert_eq!(
        rows(
            &srv,
            "SELECT region, hosts FROM cagg_distinct_group ORDER BY region"
        )
        .await,
        [["eu", "2"], ["us", "1"]],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_count_over_no_value_is_zero() {
    let srv = refreshed_view(
        "cagg_distinct_null",
        "count_distinct(mem_usage) AS mems",
        "",
    )
    .await;
    assert_eq!(
        rows(&srv, "SELECT mems FROM cagg_distinct_null").await,
        [["0"]],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_count_and_sum_of_a_numeric_column() {
    let srv = refreshed_view(
        "cagg_distinct_num",
        "count_distinct(cpu_usage) AS cpus, COUNT(*) AS samples",
        "",
    )
    .await;
    assert_eq!(
        rows(&srv, "SELECT cpus, samples FROM cagg_distinct_num").await,
        [["3", "4"]],
    );
}
