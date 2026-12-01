// SPDX-License-Identifier: BUSL-1.1

//! HTTP `/v1/query` must materialize `QueryOp::ProviderScan` plans before
//! dispatching (matching pgwire, NDJSON, and WebSocket) so continuous
//! aggregates and catalog relations return rows instead of 0 rows.

use crate::harness::TestServer;

async fn http_query_rows(http_port: u16, sql: &str) -> Vec<serde_json::Value> {
    let url = format!("http://127.0.0.1:{http_port}/v1/query");
    let resp = reqwest::Client::new()
        .post(&url)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .expect("POST /v1/query");
    assert!(
        resp.status().is_success(),
        "query must succeed over HTTP: {} -- sql={sql}",
        resp.status()
    );
    let body: serde_json::Value = resp.json().await.expect("decode JSON body");
    body["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("`rows` array present in body: {body:?}"))
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_query_materializes_continuous_aggregate_and_information_schema() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION metrics (ts BIGINT TIME_KEY, host TEXT, cpu DOUBLE) \
             WITH (engine='timeseries', time_range=86400000)",
        )
        .await
        .expect("create timeseries");
    server
        .exec("INSERT INTO metrics (ts, host, cpu) VALUES (1000, 'h1', 42.5), (2000, 'h1', 57.5)")
        .await
        .expect("seed metrics");
    server
        .exec(
            "CREATE CONTINUOUS AGGREGATE metrics_1m ON metrics \
             BUCKET 60000 AGGREGATE sum(cpu) AS total_cpu, count(*) AS samples",
        )
        .await
        .expect("create continuous aggregate");
    server
        .exec("REFRESH CONTINUOUS AGGREGATE metrics_1m")
        .await
        .expect("refresh continuous aggregate");

    let agg_rows = http_query_rows(server.http_port, "SELECT * FROM metrics_1m").await;
    assert_eq!(
        agg_rows.len(),
        1,
        "expected 1 aggregate bucket: {agg_rows:?}"
    );
    assert_eq!(agg_rows[0]["samples"], serde_json::json!(2));

    let info_rows = http_query_rows(
        server.http_port,
        "SELECT table_name FROM information_schema.tables WHERE table_name = 'metrics'",
    )
    .await;
    assert_eq!(
        info_rows.len(),
        1,
        "expected information_schema.tables row over HTTP: {info_rows:?}"
    );
}
