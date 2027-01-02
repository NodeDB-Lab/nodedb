// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring `SELECT DISTINCT ... ORDER BY` rejects sort expressions
//! absent from the select list with SQLSTATE 42P10.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_order_by_unprojected_expression_returns_42p10() {
    let srv = TestServer::start().await;
    srv.exec("CREATE TABLE dist_ord (id INT PRIMARY KEY, g TEXT, v INT)")
        .await
        .expect("create table");
    srv.exec("INSERT INTO dist_ord VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)")
        .await
        .expect("insert rows");

    for bad_sql in [
        "SELECT DISTINCT g FROM dist_ord ORDER BY id",
        "SELECT DISTINCT g FROM dist_ord ORDER BY g, v",
        "SELECT DISTINCT g FROM dist_ord ORDER BY v + 1",
    ] {
        let err = srv
            .exec(bad_sql)
            .await
            .expect_err(&format!("must refuse `{bad_sql}`"));
        assert!(
            err.contains("SQLSTATE 42P10"),
            "expected SQLSTATE 42P10 for `{bad_sql}`, got: {err}"
        );
    }

    let ok_alias = srv
        .query_text("SELECT DISTINCT g AS grp FROM dist_ord ORDER BY grp")
        .await
        .expect("SELECT DISTINCT with alias in ORDER BY must succeed");
    assert_eq!(ok_alias, vec!["a", "b"]);

    let ok_pos = srv
        .query_text("SELECT DISTINCT g FROM dist_ord ORDER BY 1 DESC")
        .await
        .expect("SELECT DISTINCT with positional ORDER BY must succeed");
    assert_eq!(ok_pos, vec!["b", "a"]);

    let ok_star = srv
        .query_text_joined("SELECT DISTINCT * FROM dist_ord ORDER BY id")
        .await
        .expect("SELECT DISTINCT * ORDER BY column must succeed");
    assert_eq!(ok_star.len(), 3);
}
