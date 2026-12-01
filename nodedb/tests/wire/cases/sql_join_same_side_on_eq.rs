// SPDX-License-Identifier: BUSL-1.1

//! A `JOIN ... ON a.id = b.aid AND b.u = b.v` (or `AND a.x = a.y`) must keep
//! same-side column equalities as join predicates rather than turning them into
//! cross-side hash keys.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_same_side_on_equality_filters_correctly() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION js_a (id INT PRIMARY KEY, x INT, y INT) WITH (engine='columnar')")
        .await
        .unwrap();
    server
        .exec("CREATE COLLECTION js_b (aid INT PRIMARY KEY, u INT, v INT) WITH (engine='columnar')")
        .await
        .unwrap();

    server
        .exec("INSERT INTO js_a (id, x, y) VALUES (1, 10, 10), (2, 10, 99), (3, 5, 5)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO js_b (aid, u, v) VALUES (1, 7, 7), (2, 8, 8), (3, 1, 2)")
        .await
        .unwrap();

    // Right-side column equality `b.u = b.v` must select matched pairs where u == v (rows 1 and 2).
    let right_rows = server
        .query_text(
            "SELECT a.id FROM js_a a JOIN js_b b ON a.id = b.aid AND b.u = b.v ORDER BY a.id",
        )
        .await
        .unwrap();
    assert_eq!(
        right_rows,
        vec!["1", "2"],
        "right-side ON eq: {right_rows:?}"
    );

    // Left-side column equality `a.x = a.y` must select rows 1 and 3.
    let left_rows = server
        .query_text(
            "SELECT a.id FROM js_a a JOIN js_b b ON a.id = b.aid AND a.x = a.y ORDER BY a.id",
        )
        .await
        .unwrap();
    assert_eq!(left_rows, vec!["1", "3"], "left-side ON eq: {left_rows:?}");

    // In a LEFT JOIN, `b.u = b.v` in ON null-extends row 3 rather than dropping it.
    let outer_rows = server
        .query_rows(
            "SELECT a.id, b.aid FROM js_a a LEFT JOIN js_b b ON a.id = b.aid AND b.u = b.v ORDER BY a.id",
        )
        .await
        .unwrap();
    assert_eq!(
        outer_rows.len(),
        3,
        "LEFT JOIN must keep all 3 left rows: {outer_rows:?}"
    );
    assert_eq!(outer_rows[2][0], "3");
    assert!(
        outer_rows[2][1].is_empty() || outer_rows[2][1] == "NULL",
        "row 3 must have NULL right side, got {:?}",
        outer_rows[2]
    );
}
