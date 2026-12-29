// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for `t.*` over derived tables and CTEs with an explicit inner
//! SELECT list: a vector subquery must not leak its unprojected vector column,
//! and column order must follow the inner SELECT list on schemaless and vector
//! sources.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn derived_star_follows_inner_select_list_without_leaking_unprojected_columns() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION ve_star_sub (id TEXT PRIMARY KEY, g TEXT, n INT, s TEXT, b BOOL) \
         WITH (engine = 'document_schemaless')",
    )
    .await
    .expect("create ve_star_sub");
    srv.exec("CREATE VECTOR INDEX idx_ve_star_sub ON ve_star_sub METRIC cosine DIM 3")
        .await
        .expect("create vector index");
    srv.exec(
        "INSERT INTO ve_star_sub (id, g, n, s, b, embedding) VALUES \
         ('v1', 'a', 1, 'hi', true, ARRAY[1.0, 0.0, 0.1]), \
         ('v2', 'b', 2, 'lo', false, ARRAY[0.9, 0.1, 0.1])",
    )
    .await
    .expect("insert ve_star_sub");

    let vec_cols = srv
        .query_column_names(
            "SELECT t.*, upper(t.s) \
             FROM (SELECT id, g, n, s, b FROM ve_star_sub \
                   ORDER BY vector_distance(embedding, [1.0, 0.0, 0.1]) LIMIT 2) t",
        )
        .await
        .expect("vector subquery t.*");
    assert_eq!(vec_cols, vec!["id", "g", "n", "s", "b", "upper(s)"]);

    let vec_ordered_cols = srv
        .query_column_names(
            "SELECT t.*, upper(t.s) \
             FROM (SELECT id, g, n, s, b FROM ve_star_sub \
                   ORDER BY vector_distance(embedding, [1.0, 0.0, 0.1]) LIMIT 2) t \
             ORDER BY t.id",
        )
        .await
        .expect("ordered vector subquery t.*");
    assert_eq!(vec_ordered_cols, vec!["id", "g", "n", "s", "b", "upper(s)"]);

    // Schemaless derived table with an explicit non-alphabetical SELECT list
    // and an extra unprojected field keeps the inner SELECT order and hides
    // the extra field.
    srv.exec("CREATE COLLECTION sl_star_sub WITH (engine = 'document_schemaless')")
        .await
        .expect("create sl_star_sub");
    srv.exec(
        "INSERT INTO sl_star_sub (id, s, n, g, b, extra) VALUES \
         ('s1', 'hi', 1, 'a', true, 'hidden')",
    )
    .await
    .expect("insert sl_star_sub");

    let sl_cols = srv
        .query_column_names(
            "SELECT t.*, upper(t.s) \
             FROM (SELECT id, g, n, s, b FROM sl_star_sub) t",
        )
        .await
        .expect("schemaless subquery t.*");
    assert_eq!(sl_cols, vec!["id", "g", "n", "s", "b", "upper(s)"]);

    // Joining a vector subquery must not leak `embedding` under `t.*`.
    srv.exec(
        "CREATE COLLECTION r_star_sub (id TEXT PRIMARY KEY, tag TEXT) \
         WITH (engine = 'document_strict')",
    )
    .await
    .expect("create r_star_sub");
    srv.exec("INSERT INTO r_star_sub (id, tag) VALUES ('v1', 'ok')")
        .await
        .expect("insert r_star_sub");

    let join_cols = srv
        .query_column_names(
            "SELECT t.*, r.tag \
             FROM (SELECT id, g, n, s, b FROM ve_star_sub \
                   ORDER BY vector_distance(embedding, [1.0, 0.0, 0.1]) LIMIT 2) t \
             JOIN r_star_sub r ON t.id = r.id",
        )
        .await
        .expect("joined vector subquery t.*");
    assert_eq!(join_cols, vec!["id", "g", "n", "s", "b", "tag"]);
}
