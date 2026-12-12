// SPDX-License-Identifier: BUSL-1.1

//! `SEARCH ... USING VECTOR` on a column with no vector index answers 42704, even
//! when the collection holds a collection-level index on another column. The
//! collection-level index covers the default `embedding` column only.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_on_a_column_without_an_index_is_refused() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION sc").await.unwrap();
    server
        .exec("INSERT INTO sc (id, embedding, other) VALUES ('x', ARRAY[1.0, 0.0, 0.0], ARRAY[1.0, 0.0, 0.0])")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX sc_idx ON sc METRIC l2 DIM 3")
        .await
        .unwrap();

    // The default column is covered.
    let rows = server
        .query_text("SEARCH sc USING VECTOR(embedding, ARRAY[1.0, 0.0, 0.0], 1)")
        .await
        .expect("the indexed default column answers");
    assert_eq!(rows.len(), 1, "{rows:?}");

    // Any other column is not.
    for column in ["other", "nosuch"] {
        server
            .expect_error(
                &format!("SEARCH sc USING VECTOR({column}, ARRAY[1.0, 0.0, 0.0], 1)"),
                "vector index on 'sc'",
            )
            .await;
        server
            .expect_error(
                &format!("SEARCH sc USING VECTOR({column}, ARRAY[1.0, 0.0, 0.0], 1)"),
                "SQLSTATE 42704",
            )
            .await;
    }
}
