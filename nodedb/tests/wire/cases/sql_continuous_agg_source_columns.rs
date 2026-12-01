// SPDX-License-Identifier: BUSL-1.1

//! `CREATE CONTINUOUS AGGREGATE` must reject nonexistent `AGGREGATE` and
//! `GROUP BY` columns with SQLSTATE `42703` instead of silently storing a
//! broken aggregate definition.

use crate::harness::TestServer;

const UNDEFINED_COLUMN: &str = "42703";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_aggregate_rejects_unknown_source_columns() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION cpu_metrics (ts BIGINT TIME_KEY, host TEXT, cpu_usage FLOAT) \
             WITH (engine='timeseries')",
        )
        .await
        .unwrap();

    server
        .expect_error(
            "CREATE CONTINUOUS AGGREGATE bad_agg ON cpu_metrics BUCKET '1m' \
             AGGREGATE SUM(cpu_usge)",
            UNDEFINED_COLUMN,
        )
        .await;

    server
        .expect_error(
            "CREATE CONTINUOUS AGGREGATE bad_gb ON cpu_metrics BUCKET '1m' \
             AGGREGATE COUNT(*) GROUP BY hst",
            UNDEFINED_COLUMN,
        )
        .await;

    // Valid declared columns still succeed, including case-insensitive column matching.
    server
        .exec(
            "CREATE CONTINUOUS AGGREGATE good_agg ON cpu_metrics BUCKET '1m' \
             AGGREGATE SUM(CPU_USAGE) AS total, COUNT(*) AS n GROUP BY HOST",
        )
        .await
        .unwrap();
}
