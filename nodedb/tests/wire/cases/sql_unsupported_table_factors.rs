// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring unsupported FROM table factors return typed errors.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unnest_and_unknown_tvf_return_feature_not_supported() {
    let srv = TestServer::start().await;

    let unnest_err = srv
        .exec("SELECT * FROM UNNEST(ARRAY[1, 2, 3]) AS u(x)")
        .await
        .expect_err("UNNEST in FROM must be refused");
    assert!(
        unnest_err.contains("SQLSTATE 0A000"),
        "expected SQLSTATE 0A000 for UNNEST, got: {unnest_err}"
    );

    let tvf_err = srv
        .exec("SELECT * FROM generate_series(1, 3) AS g(x)")
        .await
        .expect_err("unknown table-valued function must be refused");
    assert!(
        tvf_err.contains("SQLSTATE 0A000"),
        "expected SQLSTATE 0A000 for TVF, got: {tvf_err}"
    );

    let unaliased_err = srv
        .exec("SELECT * FROM (SELECT 1)")
        .await
        .expect_err("unaliased derived subquery must be refused");
    assert!(
        unaliased_err.contains("alias"),
        "expected alias error for unaliased subquery, got: {unaliased_err}"
    );
}
