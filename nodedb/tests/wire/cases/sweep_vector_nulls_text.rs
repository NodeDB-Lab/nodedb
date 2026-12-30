// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire regression tests for Track 2:
//! - `#776`: PK-filtered `ORDER BY vector_distance` and `DELETE ... WHERE id IN (...)`
//!   never include or delete `NULL`-vector rows outside `filter_bitmap`.
//! - `#778`: `text_match` on `engine='vector'` keeps the primary vector column
//!   and sorts by `vector_distance`.
//! - `#779`: `ORDER BY vector_distance` returns SQL `NULL` (never `NaN`) for
//!   rows whose vector column is `NULL`.

use crate::harness::TestServer;

#[tokio::test]
async fn pk_filtered_vector_search_and_delete_exclude_null_vector_rows() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION s776 (id TEXT PRIMARY KEY, title TEXT, e VECTOR(3)) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec(
            "INSERT INTO s776 (id, title, e) VALUES \
             ('a', 'one', ARRAY[1.0, 0.0, 0.0]), \
             ('b', 'two', ARRAY[0.0, 1.0, 0.0])",
        )
        .await
        .expect("insert vector rows");
    server
        .exec("INSERT INTO s776 (id, title) VALUES ('n', 'three')")
        .await
        .expect("insert null vector row");

    let one = server
        .query_text(
            "SELECT id FROM s776 WHERE id = 'b' \
             ORDER BY vector_distance(e, ARRAY[1.0, 0.0, 0.0]) LIMIT 5",
        )
        .await
        .expect("where id = b");
    assert_eq!(one, vec!["b"]);

    let none = server
        .query_text(
            "SELECT id FROM s776 WHERE id = 'zzz' \
             ORDER BY vector_distance(e, ARRAY[1.0, 0.0, 0.0]) LIMIT 5",
        )
        .await
        .expect("where id = zzz");
    assert!(none.is_empty(), "expected no rows, got {none:?}");

    let pair = server
        .query_text(
            "SELECT id FROM s776 WHERE id IN ('a', 'b') \
             ORDER BY vector_distance(e, ARRAY[1.0, 0.0, 0.0]) LIMIT 5",
        )
        .await
        .expect("where id in (a, b)");
    assert_eq!(pair, vec!["a", "b"]);

    server
        .exec(
            "DELETE FROM s776 WHERE id IN (\
               SELECT id FROM s776 WHERE id = 'b' \
               ORDER BY vector_distance(e, ARRAY[1.0, 0.0, 0.0]) LIMIT 5)",
        )
        .await
        .expect("delete via pk vector subquery");

    let remaining = server
        .query_text("SELECT id FROM s776 ORDER BY id")
        .await
        .expect("remaining rows");
    assert_eq!(remaining, vec!["a", "n"]);
}

#[tokio::test]
async fn text_match_on_vector_primary_preserves_vector_and_distance_order() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION s778 (id TEXT PRIMARY KEY, e VECTOR(3), t TEXT) \
             WITH (engine='vector', vector_field='e', dim=3)",
        )
        .await
        .expect("create vector collection");
    server
        .exec("CREATE SEARCH INDEX s778_t ON s778 FIELDS t")
        .await
        .expect("create search index");
    server
        .exec(
            "INSERT INTO s778 (id, e, t) VALUES \
             ('a', ARRAY[0.0, 1.0, 0.0], 'red car'), \
             ('b', ARRAY[1.0, 0.0, 0.0], 'red bike'), \
             ('c', ARRAY[0.5, 0.5, 0.0], 'blue car')",
        )
        .await
        .expect("insert rows");

    let nearest = server
        .query_text(
            "SELECT id FROM s778 WHERE text_match(t, 'red') \
             ORDER BY vector_distance(e, ARRAY[1.0, 0.0, 0.0]) LIMIT 1",
        )
        .await
        .expect("nearest text_match");
    assert_eq!(nearest, vec!["b"]);

    let rows = server
        .query_rows("SELECT id, e FROM s778 WHERE text_match(t, 'red') ORDER BY id")
        .await
        .expect("select id, e");
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert!(
            row[1] != "NULL" && !row[1].is_empty(),
            "expected non-NULL vector for row {}, got {:?}",
            row[0],
            row[1]
        );
    }
}

#[tokio::test]
async fn order_by_vector_distance_emits_null_not_nan_for_null_vector() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION s779 (id TEXT PRIMARY KEY, e VECTOR(3)) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO s779 (id, e) VALUES ('a', ARRAY[1.0, 0.0, 0.0])")
        .await
        .expect("insert vector row");
    server
        .exec("INSERT INTO s779 (id) VALUES ('n')")
        .await
        .expect("insert null row");

    let rows = server
        .query_rows(
            "SELECT id, vector_distance(e, ARRAY[1.0, 0.0, 0.0]) AS d FROM s779 \
             ORDER BY vector_distance(e, ARRAY[1.0, 0.0, 0.0]) LIMIT 5",
        )
        .await
        .expect("order by vector_distance");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "a");
    assert_eq!(rows[1][0], "n");
    assert!(
        rows[1][1] != "NaN" && rows[1][1] != "nan",
        "expected NULL distance for NULL vector row, got {:?}",
        rows[1][1]
    );
}
