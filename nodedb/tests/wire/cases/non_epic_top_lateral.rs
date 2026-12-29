// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `#770` (`SELECT TOP` refusal) and `#771`
//! (`FETCH FIRST n ROWS ONLY` inside `LATERAL` subqueries).

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_top_refused_and_lateral_fetch_honored() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION ne_p (id TEXT PRIMARY KEY, name TEXT) WITH (engine='document_strict')",
    )
    .await
    .expect("create ne_p");
    srv.exec(
        "CREATE COLLECTION ne_c (id TEXT PRIMARY KEY, pid TEXT, v BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create ne_c");
    srv.exec("INSERT INTO ne_p (id, name) VALUES ('p1', 'one'), ('p2', 'two')")
        .await
        .expect("insert ne_p");
    srv.exec(
        "INSERT INTO ne_c (id, pid, v) VALUES \
         ('c1', 'p1', 10), ('c2', 'p1', 20), ('c3', 'p1', 30), \
         ('c4', 'p2', 5), ('c5', 'p2', 15)",
    )
    .await
    .expect("insert ne_c");

    // #770: SELECT TOP must fail with SQLSTATE 0A000 at any nesting depth.
    for sql in [
        "SELECT TOP 1 id FROM ne_p",
        "SELECT * FROM (SELECT TOP 1 id FROM ne_p) s",
        "WITH q AS (SELECT TOP 1 id FROM ne_p) SELECT * FROM q",
    ] {
        let err = srv
            .query_rows(sql)
            .await
            .expect_err("SELECT TOP must be rejected");
        assert!(
            err.to_string().contains("0A000") || err.to_string().contains("not supported"),
            "{sql}: unexpected error: {err}"
        );
    }

    // #771: FETCH FIRST n ROWS ONLY inside LATERAL bounds each outer row.
    let top2 = srv
        .query_rows(
            "SELECT p.id, x.v FROM ne_p p \
             JOIN LATERAL (SELECT v FROM ne_c c WHERE c.pid = p.id \
                           ORDER BY v DESC FETCH FIRST 2 ROWS ONLY) x ON TRUE \
             ORDER BY p.id, x.v DESC",
        )
        .await
        .expect("lateral fetch first 2");
    assert_eq!(
        top2,
        vec![
            vec!["p1", "30"],
            vec!["p1", "20"],
            vec!["p2", "15"],
            vec!["p2", "5"],
        ]
    );

    // #771: FETCH NEXT ROW ONLY defaults to 1 row per outer row.
    let top1 = srv
        .query_rows(
            "SELECT p.id, x.v FROM ne_p p \
             JOIN LATERAL (SELECT v FROM ne_c c WHERE c.pid = p.id \
                           ORDER BY v DESC FETCH NEXT ROW ONLY) x ON TRUE \
             ORDER BY p.id",
        )
        .await
        .expect("lateral fetch next row");
    assert_eq!(top1, vec![vec!["p1", "30"], vec!["p2", "15"]]);
}
