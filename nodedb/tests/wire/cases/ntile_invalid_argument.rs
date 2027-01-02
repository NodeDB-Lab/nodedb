// SPDX-License-Identifier: BUSL-1.1

//! `ntile(0)` and `ntile(-1)` answer SQLSTATE 22014
//! (`invalid_argument_for_ntile_function`), while positive counts and NULL
//! succeed.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ntile_non_positive_bucket_count_returns_22014() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION nt_rows (id INT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("create nt_rows");
    server
        .exec("INSERT INTO nt_rows (id) VALUES (1), (2), (3)")
        .await
        .expect("insert nt_rows");

    server
        .expect_error(
            "SELECT ntile(0) OVER (ORDER BY id) FROM nt_rows",
            "SQLSTATE 22014",
        )
        .await;
    server
        .expect_error(
            "SELECT ntile(-1) OVER (ORDER BY id) FROM nt_rows",
            "SQLSTATE 22014",
        )
        .await;

    let buckets = server
        .query_text("SELECT ntile(2) OVER (ORDER BY id) FROM nt_rows ORDER BY id")
        .await
        .expect("ntile(2)");
    assert_eq!(buckets, ["1", "1", "2"]);

    let null_buckets = server
        .query_text("SELECT ntile(NULL) OVER (ORDER BY id) FROM nt_rows ORDER BY id")
        .await
        .expect("ntile(NULL)");
    assert_eq!(null_buckets, ["", "", ""]);
}
