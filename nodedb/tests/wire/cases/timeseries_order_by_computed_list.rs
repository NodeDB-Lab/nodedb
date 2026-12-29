// SPDX-License-Identifier: BUSL-1.1

//! `ORDER BY` on a timeseries scan whose SELECT list renames or computes a
//! column. The sort key is a stored column the output does not hold.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timeseries_scan_sorts_before_it_builds_the_select_list() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION ts_order (ts TIMESTAMP TIME_KEY, id VARCHAR, n INT) \
         WITH (engine='timeseries')",
        "INSERT INTO ts_order (ts, id, n) VALUES \
         ('2024-01-01 00:00:00', 'a', 1), \
         ('2024-01-01 00:01:00', 'b', 3), \
         ('2024-01-01 00:02:00', 'c', 2)",
    ] {
        server.exec(sql).await.expect(sql);
    }

    for (sql, expected) in [
        (
            "SELECT id FROM ts_order ORDER BY id DESC",
            vec!["c", "b", "a"],
        ),
        (
            "SELECT id AS k FROM ts_order ORDER BY k DESC",
            vec!["c", "b", "a"],
        ),
        (
            "SELECT id AS k FROM ts_order ORDER BY id DESC",
            vec!["c", "b", "a"],
        ),
        (
            "SELECT id AS k FROM ts_order ORDER BY n DESC",
            vec!["b", "c", "a"],
        ),
        (
            "SELECT n + 1 AS v FROM ts_order ORDER BY v DESC",
            vec!["4", "3", "2"],
        ),
        (
            "SELECT id AS k FROM ts_order ORDER BY n DESC LIMIT 1",
            vec!["b"],
        ),
    ] {
        assert_eq!(server.query_text(sql).await.expect(sql), expected, "{sql}");
    }
}
