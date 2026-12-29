// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for Round 3 Track 3:
//! - `#739`: CTE inside derived table, joined derived table, nested CTE, and `EXISTS`.
//! - `#727`: `AS OF SYSTEM TIME` / `AS OF VALID TIME` with integer ms or `NOW()`
//!   directly before `)` or `JOIN`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nested_cte_in_derived_join_cte_and_exists() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION r3_a (id TEXT PRIMARY KEY, n BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create r3_a");
    srv.exec("INSERT INTO r3_a (id, n) VALUES ('1', 10), ('2', 20)")
        .await
        .expect("insert r3_a");

    // Derived table containing WITH.
    let derived = srv
        .query_rows(
            "SELECT id, n FROM \
             (WITH x AS (SELECT id, n FROM r3_a) SELECT id, n FROM x) t \
             ORDER BY id",
        )
        .await
        .expect("derived with cte");
    assert_eq!(derived, vec![vec!["1", "10"], vec!["2", "20"]]);

    // Joined derived table containing WITH.
    let joined = srv
        .query_rows(
            "SELECT r3_a.id FROM r3_a \
             JOIN (WITH x AS (SELECT id FROM r3_a) SELECT id FROM x) t \
             ON t.id = r3_a.id \
             ORDER BY r3_a.id",
        )
        .await
        .expect("joined derived with cte");
    assert_eq!(joined, vec![vec!["1"], vec!["2"]]);

    // Nested CTE inside another CTE.
    let nested_cte = srv
        .query_rows(
            "WITH y AS (WITH x AS (SELECT id, n FROM r3_a) SELECT id, n FROM x) \
             SELECT id FROM y ORDER BY id",
        )
        .await
        .expect("nested cte");
    assert_eq!(nested_cte, vec![vec!["1"], vec!["2"]]);

    // EXISTS containing WITH.
    let exists_cte = srv
        .query_rows(
            "SELECT id FROM r3_a \
             WHERE EXISTS (WITH x AS (SELECT id FROM r3_a WHERE n = 20) SELECT id FROM x) \
             ORDER BY id",
        )
        .await
        .expect("exists with cte");
    assert_eq!(exists_cte, vec![vec!["1"], vec!["2"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn as_of_temporal_before_closing_paren_and_join() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION r3_h (id TEXT PRIMARY KEY, n BIGINT) \
         WITH (engine='document_strict', bitemporal=true)",
    )
    .await
    .expect("create r3_h");
    srv.exec("INSERT INTO r3_h (id, n) VALUES ('x', 1)")
        .await
        .expect("insert r3_h");

    for sql in [
        "SELECT count(*) FROM (SELECT id FROM r3_h AS OF SYSTEM TIME 9999999999999) AS m",
        "WITH q AS (SELECT id FROM r3_h AS OF SYSTEM TIME 9999999999999) SELECT count(*) FROM q",
        "SELECT count(*) FROM (SELECT id FROM r3_h AS OF SYSTEM TIME NOW()) AS m",
        "SELECT count(*) FROM (SELECT id FROM r3_h AS OF VALID TIME 9999999999999) AS m",
        "SELECT count(*) FROM r3_h a AS OF SYSTEM TIME 9999999999999 JOIN r3_h b ON b.id = a.id",
    ] {
        let rows = srv
            .query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, vec![vec!["1"]], "{sql}");
    }

    let in_rows = srv
        .query_rows(
            "SELECT id FROM r3_h WHERE id IN \
             (SELECT id FROM r3_h AS OF SYSTEM TIME 9999999999999)",
        )
        .await
        .expect("IN subquery with AS OF before )");
    assert_eq!(in_rows, vec![vec!["x"]]);
}
