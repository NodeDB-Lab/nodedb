// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying unsupported SQL array column declarations on columnar
//! collections are refused with SQLSTATE 0A000 instead of downgrading to text.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_text_array_column_is_refused_with_0a000() {
    let srv = TestServer::start().await;
    let err = srv
        .exec(
            "CREATE COLLECTION col_arr_refuse (id INT PRIMARY KEY, l TEXT[]) \
             WITH (engine='columnar')",
        )
        .await
        .expect_err("TEXT[] column on columnar must be refused");
    assert!(
        err.contains("SQLSTATE 0A000"),
        "expected SQLSTATE 0A000 for TEXT[] on columnar, got: {err}"
    );
}
