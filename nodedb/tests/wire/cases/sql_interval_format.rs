// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying timestamp subtraction renders PostgreSQL interval text.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timestamp_diff_renders_postgres_interval_style() {
    let srv = TestServer::start().await;

    let nine_days = srv
        .query_text("SELECT TIMESTAMP '2026-01-10 00:00:00' - TIMESTAMP '2026-01-01 00:00:00'")
        .await
        .expect("9-day timestamp subtraction");
    assert_eq!(nine_days, vec!["9 days"]);

    let two_hours = srv
        .query_text("SELECT TIMESTAMP '2026-01-01 02:00:00' - TIMESTAMP '2026-01-01 00:00:00'")
        .await
        .expect("2-hour timestamp subtraction");
    assert_eq!(two_hours, vec!["02:00:00"]);
}
