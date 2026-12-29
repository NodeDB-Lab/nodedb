// SPDX-License-Identifier: BUSL-1.1

//! PostgreSQL 16 radix integer literals (0x, 0b, 0o), numeric underscore
//! separators (1_000), and multiline string continuations ('a'\n'b').

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg16_radix_underscores_and_multiline_strings() {
    let server = TestServer::start().await;

    let nums = server
        .query_text_joined("SELECT 0x1F, 0b101, 0o77, 1_000, 1_000.5_0")
        .await
        .expect("PG16 numeric literals");
    assert_eq!(nums, ["31\t5\t63\t1000\t1000.50"]);

    let text = server
        .query_text("SELECT 'a'\n'b'")
        .await
        .expect("multiline string continuation");
    assert_eq!(text, ["ab"]);

    let text_with_comment = server
        .query_text("SELECT 'hello ' -- line comment\n'world'")
        .await
        .expect("multiline string continuation across comment");
    assert_eq!(text_with_comment, ["hello world"]);

    // Malformed radix and underscore forms are refused as syntax errors (42601).
    for bad in [
        "SELECT 0b102",
        "SELECT 0o78",
        "SELECT 0x1G",
        "SELECT 1__000",
        "SELECT 1_000_",
    ] {
        server.expect_error(bad, "SQLSTATE 42601").await;
    }
}
