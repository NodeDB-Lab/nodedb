// SPDX-License-Identifier: BUSL-1.1

//! Integration tests for scheduled jobs.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_alter_drop_schedule() {
    let server = TestServer::start().await;

    server
        .exec("CREATE SCHEDULE cleanup CRON '0 3 * * *' AS BEGIN RETURN 1; END")
        .await
        .unwrap();

    // SHOW SCHEDULES should list it.
    let rows = server.query_text("SHOW SCHEDULES").await.unwrap();
    assert!(!rows.is_empty());

    // ALTER SCHEDULE DISABLE.
    server.exec("ALTER SCHEDULE cleanup DISABLE").await.unwrap();

    // ALTER SCHEDULE SET CRON.
    server
        .exec("ALTER SCHEDULE cleanup SET CRON '0 0 * * *'")
        .await
        .unwrap();

    // ALTER SCHEDULE ENABLE.
    server.exec("ALTER SCHEDULE cleanup ENABLE").await.unwrap();

    // SHOW SCHEDULE HISTORY — should not error.
    let _rows = server
        .query_text("SHOW SCHEDULE HISTORY cleanup")
        .await
        .unwrap();

    // DROP SCHEDULE.
    server.exec("DROP SCHEDULE cleanup").await.unwrap();
    server
        .expect_error("DROP SCHEDULE cleanup", "does not exist")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedule_validates_inner_dml_and_accepts_object_literal_now() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION sched_logs_656 TYPE DOCUMENT SCHEMALESS")
        .await
        .unwrap();

    server
        .exec(
            "CREATE SCHEDULE valid_obj_656 CRON '0 * * * *' AS \
             BEGIN INSERT INTO sched_logs_656 { kind: 'tick', ts: now() }; END",
        )
        .await
        .expect("object literal with now() must be accepted in schedule");

    server
        .expect_error(
            "CREATE SCHEDULE bad_obj_656 CRON '0 * * * *' AS \
             BEGIN INSERT INTO sched_logs_656 { bad: not_a_valid_bareword }; END",
            "SQLSTATE 42601",
        )
        .await;
}
