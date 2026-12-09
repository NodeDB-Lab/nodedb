// SPDX-License-Identifier: BUSL-1.1

//! A quota field that holds 32 bits refuses a larger value. It does not wrap
//! the value to a small number or to zero.

use crate::harness::TestServer;

const FIELDS: [&str; 5] = [
    "max_concurrent_requests",
    "max_qps",
    "max_vector_dim",
    "max_graph_depth",
    "deactivated_collection_retention_days",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_32_bit_quota_field_refuses_a_value_that_does_not_fit() {
    let server = TestServer::start().await;
    server
        .exec("CREATE TENANT quota32_t ID 7")
        .await
        .expect("create tenant");
    for field in FIELDS {
        server
            .expect_error(
                &format!("ALTER TENANT quota32_t SET QUOTA {field} = 4294967296"),
                "must be at most 4294967295",
            )
            .await;
        server
            .exec(&format!(
                "ALTER TENANT quota32_t SET QUOTA {field} = 4294967295"
            ))
            .await
            .unwrap_or_else(|e| panic!("{field} accepts the largest 32-bit value: {e}"));
    }
}
