// SPDX-License-Identifier: BUSL-1.1

//! A secondary-index range read keeps its column names under a join and
//! applies OFFSET once.

use crate::harness::TestServer;

async fn seeded() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION range_outer (id TEXT PRIMARY KEY, n INT) \
         WITH (engine='document_strict')",
        "CREATE INDEX range_outer_n ON range_outer (n)",
        "INSERT INTO range_outer (id, n) VALUES ('1', 1), ('2', 2), ('3', 3)",
        "CREATE COLLECTION range_inner (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        "INSERT INTO range_inner (id) VALUES ('1')",
    ] {
        server.exec(sql).await.unwrap();
    }
    server
}

#[tokio::test]
async fn computed_item_over_a_range_read_keeps_its_value_under_a_join() {
    let server = seeded().await;
    for predicate in [
        "EXISTS (SELECT 1 FROM range_inner)",
        "id NOT IN (SELECT id FROM range_inner)",
    ] {
        let rows = server
            .query_rows(&format!(
                "SELECT id, n + 1 FROM range_outer WHERE n >= 2 AND {predicate} ORDER BY id"
            ))
            .await
            .unwrap();
        assert_eq!(rows, vec![vec!["2", "3"], vec!["3", "4"]], "{predicate}");
    }
}

#[tokio::test]
async fn offset_over_a_range_read_skips_once() {
    let server = seeded().await;
    for (tail, expected) in [
        ("ORDER BY n LIMIT 1 OFFSET 1", vec!["2"]),
        ("ORDER BY n OFFSET 1", vec!["2", "3"]),
        ("LIMIT 2 OFFSET 1", vec!["2", "3"]),
    ] {
        let ids = server
            .query_text(&format!("SELECT id FROM range_outer WHERE n >= 1 {tail}"))
            .await
            .unwrap();
        assert_eq!(ids, expected, "{tail}");
    }
}

#[tokio::test]
async fn a_qualified_star_over_a_range_read_keeps_its_values_under_a_join() {
    let server = seeded().await;
    let rows = server
        .query_rows(
            "SELECT t.*, t.n + 1 FROM range_outer t WHERE t.n >= 3 \
             AND EXISTS (SELECT 1 FROM range_inner)",
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["3", "3", "4"]]);
}

#[tokio::test]
async fn a_computed_item_beside_a_star_over_a_range_read_reaches_the_outer_query() {
    let server = seeded().await;
    let rows = server
        .query_rows(
            "SELECT q.id, q.m FROM (SELECT *, n + 1 AS m FROM range_outer WHERE n >= 2) q \
             ORDER BY q.id",
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["2", "3"], vec!["3", "4"]]);
}

#[tokio::test]
async fn a_union_arm_in_parentheses_skips_its_own_offset() {
    let server = seeded().await;
    let ids = server
        .query_text(
            "(SELECT id FROM range_outer WHERE n >= 1 ORDER BY n OFFSET 2) UNION ALL \
             (SELECT id FROM range_outer ORDER BY n LIMIT 1 OFFSET 1) ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(ids, vec!["2", "3"]);
}

#[tokio::test]
async fn a_computed_item_over_a_range_read_keeps_the_stored_column_it_is_named_after() {
    let server = seeded().await;
    let rows = server
        .query_rows("SELECT *, n + 10 AS id FROM range_outer WHERE n >= 3")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].first().map(String::as_str), Some("3"));
    assert_eq!(rows[0].last().map(String::as_str), Some("13"));
}
