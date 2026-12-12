// SPDX-License-Identifier: BUSL-1.1

//! Wire regression test for #586: `DROP COLLECTION` (with or without `PURGE`)
//! must evict all vector-index metadata (`declared_dims`, `sparse_vector_indexes`,
//! `vector_doc_map`, pending `vector_builds`). Recreating the collection under
//! the same name without a vector index must cause `SEARCH ... USING VECTOR`
//! to return an error, not 0 rows.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_collection_clears_vector_index_metadata() {
    let server = TestServer::start().await;

    for (coll, drop_sql) in [
        ("drop_vec_no_purge", "DROP COLLECTION drop_vec_no_purge"),
        ("drop_vec_purge", "DROP COLLECTION drop_vec_purge PURGE"),
    ] {
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .expect("create collection");
        server
            .exec(&format!(
                "CREATE VECTOR INDEX idx_{coll} ON {coll} (embedding) METRIC cosine DIM 2"
            ))
            .await
            .expect("create vector index");
        server
            .exec(&format!(
                "INSERT INTO {coll} (id, embedding) VALUES ('doc1', ARRAY[1.0, 0.0])"
            ))
            .await
            .expect("insert row");

        server.exec(drop_sql).await.expect("drop collection");

        // Recreate under the same name without a vector index.
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .expect("recreate collection");

        let res = server
            .query_text(&format!(
                "SEARCH {coll} USING VECTOR(embedding, ARRAY[1.0, 0.0], 1)"
            ))
            .await;
        assert!(
            res.is_err(),
            "SEARCH ... USING VECTOR on recreated {coll} without vector index must error, got {res:?}"
        );
    }
}
