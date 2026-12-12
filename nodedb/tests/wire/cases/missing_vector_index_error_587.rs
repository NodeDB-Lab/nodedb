// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for issue #587:
//! Missing vector index returns SQLSTATE `42704` (`UNDEFINED_OBJECT`) with
//! a message naming collection & column and a pgwire HINT
//! `CREATE VECTOR INDEX ON <collection> (<column>)`.

use crate::harness::TestServer;

async fn assert_missing_vector_index(server: &TestServer, collection: &str, column: &str) {
    let sql = format!("SEARCH {collection} USING VECTOR({column}, ARRAY[1.0, 0.0, 0.0], 2)");
    let err = server
        .client
        .simple_query(&sql)
        .await
        .expect_err("SEARCH without vector index must fail");
    let db_err = err.as_db_error().expect("expected DbError");
    assert_eq!(db_err.code().code(), "42704");
    assert!(
        db_err.message().contains(collection) && db_err.message().contains(column),
        "expected collection '{collection}' and column '{column}' in message, got: {}",
        db_err.message()
    );
    let expected_hint = format!("CREATE VECTOR INDEX ON {collection} ({column})");
    assert_eq!(db_err.hint(), Some(expected_hint.as_str()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_vector_index_never_indexed_returns_42704_with_hint() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION docs_587_never")
        .await
        .unwrap();
    server
        .exec("INSERT INTO docs_587_never (id, emb) VALUES ('d1', ARRAY[1.0, 0.0, 0.0])")
        .await
        .unwrap();

    assert_missing_vector_index(&server, "docs_587_never", "emb").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_vector_index_after_drop_index_returns_42704_with_hint() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION docs_587_drop_idx")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_587_drop ON docs_587_drop_idx (emb) METRIC cosine DIM 3")
        .await
        .unwrap();
    server
        .exec("INSERT INTO docs_587_drop_idx (id, emb) VALUES ('d1', ARRAY[1.0, 0.0, 0.0])")
        .await
        .unwrap();
    server.exec("DROP INDEX idx_587_drop").await.unwrap();

    assert_missing_vector_index(&server, "docs_587_drop_idx", "emb").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_vector_index_after_drop_and_recreate_collection_returns_42704_with_hint() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION docs_587_recreate")
        .await
        .unwrap();
    server
        .exec("CREATE VECTOR INDEX idx_587_recreate ON docs_587_recreate (emb) METRIC cosine DIM 3")
        .await
        .unwrap();
    server
        .exec("DROP COLLECTION docs_587_recreate")
        .await
        .unwrap();
    server
        .exec("CREATE COLLECTION docs_587_recreate")
        .await
        .unwrap();

    assert_missing_vector_index(&server, "docs_587_recreate", "emb").await;
}
