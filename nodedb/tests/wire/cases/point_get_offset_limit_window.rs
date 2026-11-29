// SPDX-License-Identifier: BUSL-1.1

//! A `WHERE <pk> = X` plan with an `OFFSET`, a `LIMIT 0`, or a window
//! function must not become a `PointGet`: that plan has no field for any of
//! the three, and an always-one-row point lookup cannot express "skip this
//! row" or "stop before this row".

use crate::harness::TestServer;

async fn seed(server: &TestServer) {
    server
        .exec(
            "CREATE COLLECTION pg_olw (id TEXT PRIMARY KEY, v INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create");
    server
        .exec("INSERT INTO pg_olw (id, v) VALUES ('a', 1)")
        .await
        .expect("seed row");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offset_past_the_one_row_answers_no_rows() {
    let server = TestServer::start().await;
    seed(&server).await;

    let rows = server
        .query_rows("SELECT v FROM pg_olw WHERE id = 'a' OFFSET 1")
        .await
        .expect("offset 1 over a point lookup");
    assert_eq!(rows.len(), 0, "{rows:?}");

    let rows = server
        .query_rows("SELECT v FROM pg_olw WHERE id = 'a' OFFSET 0")
        .await
        .expect("offset 0 over a point lookup");
    assert_eq!(rows.len(), 1, "{rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_zero_limit_answers_no_rows() {
    let server = TestServer::start().await;
    seed(&server).await;

    let rows = server
        .query_rows("SELECT v FROM pg_olw WHERE id = 'a' LIMIT 0")
        .await
        .expect("limit 0 over a point lookup");
    assert_eq!(rows.len(), 0, "{rows:?}");

    let rows = server
        .query_rows("SELECT v FROM pg_olw WHERE id = 'a' LIMIT 1")
        .await
        .expect("limit 1 over a point lookup");
    assert_eq!(rows.len(), 1, "{rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_function_over_a_point_lookup_is_not_refused() {
    let server = TestServer::start().await;
    seed(&server).await;

    let rows = server
        .query_rows("SELECT v, ROW_NUMBER() OVER (ORDER BY v) FROM pg_olw WHERE id = 'a'")
        .await
        .expect("a window function must run the window evaluator, not the point-lookup path");
    assert_eq!(rows.len(), 1, "{rows:?}");
}
