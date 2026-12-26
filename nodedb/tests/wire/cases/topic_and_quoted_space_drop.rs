// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for Track 5:
//! - `#696`: `CREATE TOPIC IF NOT EXISTS <name>` creates `<name>`, not `"if"`;
//!   repeating it is a no-op; plain `CREATE TOPIC <existing>` returns `42710`.
//! - `#699`: Quoted names containing spaces can be dropped (with and without
//!   `IF EXISTS`) for procedures, triggers, schedules, and change streams.

use crate::harness::TestServer;

#[tokio::test]
async fn create_topic_if_not_exists_uses_real_name() {
    let server = TestServer::start().await;

    server
        .exec("CREATE TOPIC IF NOT EXISTS events")
        .await
        .expect("CREATE TOPIC IF NOT EXISTS events");
    server
        .exec("CREATE TOPIC IF NOT EXISTS events")
        .await
        .expect("repeating CREATE TOPIC IF NOT EXISTS must be a no-op");
    server
        .exec("CREATE TOPIC IF NOT EXISTS orders")
        .await
        .expect("CREATE TOPIC IF NOT EXISTS orders");

    let topics = server.query_text("SHOW TOPICS").await.expect("SHOW TOPICS");
    assert!(
        topics.iter().any(|t| t == "events"),
        "expected 'events' in {topics:?}"
    );
    assert!(
        topics.iter().any(|t| t == "orders"),
        "expected 'orders' in {topics:?}"
    );
    assert!(
        !topics.iter().any(|t| t.eq_ignore_ascii_case("if")),
        "must not create a topic named 'if': {topics:?}"
    );

    server.expect_error("CREATE TOPIC events", "42710").await;
}

#[tokio::test]
async fn drop_quoted_name_with_space_across_object_kinds() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION qsp_src (id TEXT PRIMARY KEY)")
        .await
        .expect("create qsp_src");
    server
        .exec("CREATE COLLECTION qsp_log (id TEXT PRIMARY KEY)")
        .await
        .expect("create qsp_log");

    // Procedure
    server
        .exec("CREATE PROCEDURE \"add row\"() AS BEGIN RETURN 1; END")
        .await
        .expect("create quoted procedure");
    server
        .exec("DROP PROCEDURE \"add row\"")
        .await
        .expect("drop quoted procedure");
    server
        .exec("DROP PROCEDURE IF EXISTS \"add row\"")
        .await
        .expect("drop if exists quoted procedure");

    // Trigger
    server
        .exec(
            "CREATE TRIGGER \"add row\" AFTER INSERT ON qsp_src FOR EACH ROW \
             BEGIN INSERT INTO qsp_log (id) VALUES (NEW.id); END",
        )
        .await
        .expect("create quoted trigger");
    server
        .exec("DROP TRIGGER \"add row\"")
        .await
        .expect("drop quoted trigger");
    server
        .exec("DROP TRIGGER IF EXISTS \"add row\"")
        .await
        .expect("drop if exists quoted trigger");

    // Schedule
    server
        .exec("CREATE SCHEDULE \"add row\" CRON '0 3 * * *' AS BEGIN RETURN 1; END")
        .await
        .expect("create quoted schedule");
    server
        .exec("DROP SCHEDULE \"add row\"")
        .await
        .expect("drop quoted schedule");
    server
        .exec("DROP SCHEDULE IF EXISTS \"add row\"")
        .await
        .expect("drop if exists quoted schedule");

    // Change stream
    server
        .exec("CREATE CHANGE STREAM \"add row\" ON qsp_src")
        .await
        .expect("create quoted change stream");
    server
        .exec("DROP CHANGE STREAM \"add row\"")
        .await
        .expect("drop quoted change stream");
    server
        .exec("DROP CHANGE STREAM IF EXISTS \"add row\"")
        .await
        .expect("drop if exists quoted change stream");
}
