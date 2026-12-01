// SPDX-License-Identifier: BUSL-1.1

//! `engine='spatial'` does not carry bitemporal valid-time tracking, so
//! `CREATE COLLECTION ... WITH (engine='spatial', bitemporal=true)` (or trailing
//! `BITEMPORAL`) must be refused with SQLSTATE `0A000`.

use crate::harness::TestServer;

const FEATURE_NOT_SUPPORTED: &str = "0A000";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_refuses_bitemporal_option_and_flag() {
    let server = TestServer::start().await;

    server
        .expect_error(
            "CREATE COLLECTION sp_bi_opt (id INT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX) \
             WITH (engine='spatial', bitemporal=true)",
            FEATURE_NOT_SUPPORTED,
        )
        .await;

    server
        .expect_error(
            "CREATE COLLECTION sp_bi_flag (id INT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX) \
             WITH (engine='spatial') BITEMPORAL",
            FEATURE_NOT_SUPPORTED,
        )
        .await;

    // Without bitemporal, spatial creation still succeeds.
    server
        .exec(
            "CREATE COLLECTION sp_plain (id INT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();
}
