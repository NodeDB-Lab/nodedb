// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for `CREATE TOPIC ... WITH (RETENTION = ...)`.
//!
//! Invalid or overflowing retention durations must fail with SQLSTATE `42601`
//! without creating the topic.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_topic_rejects_invalid_and_overflowing_retention_over_wire() {
    let server = TestServer::start().await;

    server
        .exec("CREATE TOPIC topic_valid WITH (RETENTION = '2 hours')")
        .await
        .expect("valid topic retention must succeed");

    for (name, retention) in [
        ("topic_overflow_h", "5124095576030432 hours"),
        ("topic_overflow_h_max", "18446744073709551615 hours"),
        ("topic_overflow_m", "307445734561825861 minutes"),
        ("topic_overflow_d", "213503982334602 days"),
        ("topic_bad_text", "not_a_duration"),
        ("topic_empty", ""),
    ] {
        let sql = format!("CREATE TOPIC {name} WITH (RETENTION = '{retention}')");
        server.expect_error(&sql, "SQLSTATE 42601").await;
    }

    let rows = server
        .query_named_rows("SHOW TOPICS")
        .await
        .expect("SHOW TOPICS");
    assert_eq!(rows.len(), 1, "only valid topic should exist: {rows:?}");
    assert_eq!(rows[0].get("name").map(String::as_str), Some("topic_valid"));
    assert_eq!(
        rows[0].get("retention_secs").map(String::as_str),
        Some("7200")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_topic_if_exists_handles_missing_existing_and_topic_named_if() {
    let server = TestServer::start().await;

    server
        .exec("DROP TOPIC IF EXISTS nonexistent_658")
        .await
        .expect("DROP TOPIC IF EXISTS on missing topic must succeed");

    server
        .expect_error("DROP TOPIC IF EXISTS", "SQLSTATE 42601")
        .await;

    server
        .exec("CREATE TOPIC keep_me_658")
        .await
        .expect("create keep_me_658");
    server
        .exec("CREATE TOPIC \"if\"")
        .await
        .expect("create topic named if");

    server
        .exec("DROP TOPIC IF EXISTS keep_me_658")
        .await
        .expect("drop keep_me_658 with IF EXISTS");

    let rows = server
        .query_named_rows("SHOW TOPICS")
        .await
        .expect("SHOW TOPICS");
    let names: Vec<&str> = rows
        .iter()
        .filter_map(|r| r.get("name").map(String::as_str))
        .collect();
    assert_eq!(names, vec!["if"], "topic named 'if' must remain untouched");

    server
        .exec("DROP TOPIC \"if\"")
        .await
        .expect("drop topic named if");
    server
        .expect_error("DROP TOPIC \"if\"", "SQLSTATE 42704")
        .await;
}
