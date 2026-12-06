// SPDX-License-Identifier: BUSL-1.1

//! A key-value row keeps no valid interval, so a bitemporal key-value
//! collection is refused as an unsupported feature, not as a syntax error.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bitemporal_key_value_collection_is_refused_as_unsupported() {
    let server = TestServer::start().await;
    let error = server
        .exec("CREATE COLLECTION kv_bt (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv') BITEMPORAL")
        .await
        .expect_err("a bitemporal key-value collection must be refused");
    assert!(error.contains("0A000"), "{error}");
    assert!(error.contains("valid time"), "{error}");
}
