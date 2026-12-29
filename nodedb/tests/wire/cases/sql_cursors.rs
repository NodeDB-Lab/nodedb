// SPDX-License-Identifier: BUSL-1.1

//! Integration tests for server-side cursors.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declare_fetch_close() {
    let server = TestServer::start().await;

    server.exec("CREATE COLLECTION items").await.unwrap();
    server
        .exec("INSERT INTO items (id) VALUES ('item-1')")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec("DECLARE my_cursor CURSOR FOR SELECT * FROM items")
        .await
        .unwrap();
    let rows = server.query_text("FETCH 10 FROM my_cursor").await.unwrap();
    assert!(!rows.is_empty(), "cursor should return at least one row");
    server.exec("CLOSE my_cursor").await.unwrap();
    server.exec("COMMIT").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unicode_cursor_name_before_for_preserves_query_boundary() {
    let server = TestServer::start().await;

    server.exec("CREATE COLLECTION data").await.unwrap();
    server
        .exec("INSERT INTO data (id) VALUES ('d1')")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec("DECLARE cﬀﬀ CURSOR FOR SELECT * FROM data")
        .await
        .unwrap();
    let rows = server.query_text("FETCH ALL FROM cﬀﬀ").await.unwrap();
    assert!(!rows.is_empty(), "Unicode cursor should return data");
    server.exec("CLOSE cﬀﬀ").await.unwrap();
    server.exec("COMMIT").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_all_returns_data() {
    let server = TestServer::start().await;

    server.exec("CREATE COLLECTION data").await.unwrap();
    server
        .exec("INSERT INTO data (id) VALUES ('d1')")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec("DECLARE c CURSOR FOR SELECT * FROM data")
        .await
        .unwrap();
    let rows = server.query_text("FETCH ALL FROM c").await.unwrap();
    assert!(!rows.is_empty(), "FETCH ALL should return data");
    server.exec("CLOSE c").await.unwrap();
    server.exec("COMMIT").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn move_then_fetch() {
    let server = TestServer::start().await;

    server.exec("CREATE COLLECTION nums").await.unwrap();
    server
        .exec("INSERT INTO nums (id) VALUES ('n-1')")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec("DECLARE c CURSOR FOR SELECT * FROM nums")
        .await
        .unwrap();
    // MOVE past all rows, then FETCH should return nothing.
    server.exec("MOVE FORWARD 100 IN c").await.unwrap();
    let rows = server.query_text("FETCH 1 FROM c").await.unwrap();
    assert!(rows.is_empty(), "FETCH after MOVE past end should be empty");
    server.exec("CLOSE c").await.unwrap();
    server.exec("COMMIT").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scroll_cursor_fetch_prior_returns_preceding_row() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION scroll_nums (id INT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO scroll_nums (id) VALUES (1), (2), (3)")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec("DECLARE k SCROLL CURSOR FOR SELECT id FROM scroll_nums ORDER BY id")
        .await
        .unwrap();

    let first_two = server.query_text("FETCH 2 FROM k").await.unwrap();
    assert_eq!(first_two, vec!["1", "2"]);

    let prior = server.query_text("FETCH PRIOR FROM k").await.unwrap();
    assert_eq!(prior, vec!["1"]);

    let next = server.query_text("FETCH NEXT FROM k").await.unwrap();
    assert_eq!(next, vec!["2"]);

    let tail = server.query_text("FETCH ALL FROM k").await.unwrap();
    assert_eq!(tail, vec!["3"]);

    let last = server.query_text("FETCH PRIOR FROM k").await.unwrap();
    assert_eq!(last, vec!["3"]);

    server.exec("CLOSE k").await.unwrap();
    server.exec("COMMIT").await.unwrap();
}
