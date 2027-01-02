// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for aliased column type propagation through derived tables and
//! CTEs: joining an integer aliased column against a text column fails with an
//! undefined-operator error rather than silently returning empty rows.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn derived_and_cte_aliased_column_keeps_its_type_in_outer_join() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION dt_nums (id TEXT PRIMARY KEY, n INT) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create dt_nums");
    srv.exec(
        "CREATE COLLECTION dt_tags (id TEXT PRIMARY KEY, g TEXT) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create dt_tags");
    srv.exec("INSERT INTO dt_nums (id, n) VALUES ('a', 1), ('b', 2)")
        .await
        .expect("insert dt_nums");
    srv.exec("INSERT INTO dt_tags (id, g) VALUES ('t1', '1')")
        .await
        .expect("insert dt_tags");

    for bad in [
        "SELECT * FROM (SELECT t.n % 2 AS k FROM dt_nums t) q JOIN dt_tags r ON q.k = r.g",
        "SELECT * FROM (SELECT t.n AS k FROM dt_nums t) q JOIN dt_tags r ON q.k = r.g",
        "WITH q AS (SELECT t.n % 2 AS k FROM dt_nums t) SELECT * FROM q JOIN dt_tags r ON q.k = r.g",
    ] {
        srv.expect_error(bad, "operator does not exist").await;
    }

    let ok_rows = srv
        .query_rows(
            "WITH q AS (SELECT t.n AS k FROM dt_nums t) \
             SELECT q.k FROM q WHERE q.k = '2'",
        )
        .await
        .expect("untyped literal coerces against aliased integer CTE column");
    assert_eq!(ok_rows, vec![vec!["2".to_string()]]);
}
