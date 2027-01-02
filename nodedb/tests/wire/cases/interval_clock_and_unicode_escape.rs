// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying PostgreSQL signed clock intervals, case-insensitive
//! `DAY` / `DAYS` interval units, and UTF-16 surrogate pairs in `E'...'`
//! escape string constants.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interval_signed_clock_day_case_and_utf16_surrogate_escape() {
    let server = TestServer::start().await;

    assert_eq!(
        server
            .query_rows(
                "SELECT INTERVAL '+01:00:00', INTERVAL '1 DAY 01:00:00', \
                 INTERVAL '+2 DAYS +00:30:00.5', E'\\ud83d\\ude00'"
            )
            .await
            .expect("select intervals and surrogate escape"),
        vec![vec![
            "01:00:00".to_string(),
            "1 day 01:00:00".to_string(),
            "2 days 00:30:00.5".to_string(),
            "😀".to_string(),
        ]]
    );

    assert_eq!(
        server
            .query_rows("SELECT E'\\ud83d'\n'\\ude00'")
            .await
            .expect("multiline surrogate escape"),
        vec![vec!["😀".to_string()]]
    );

    let err = server
        .client
        .simple_query(r"SELECT E'\ud800'")
        .await
        .expect_err("lone high surrogate must be refused");
    assert!(err.as_db_error().is_some(), "expected DbError, got {err:?}");
}
