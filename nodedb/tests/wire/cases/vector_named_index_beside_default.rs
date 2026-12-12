// SPDX-License-Identifier: BUSL-1.1

//! A named vector index beside the collection-level index of a schemaless
//! collection leaves the default `embedding` field indexed.

use crate::harness::TestServer;

async fn search_ids(server: &TestServer, coll: &str) -> Vec<String> {
    let mut ids: Vec<String> = server
        .query_rows(&format!(
            "SEARCH {coll} USING VECTOR(embedding, ARRAY[1.0, 0.0, 0.0], 10)"
        ))
        .await
        .unwrap_or_else(|e| panic!("search {coll}: {e}"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    ids.sort();
    ids
}

async fn load(server: &TestServer, coll: &str, named_index: bool) {
    server
        .exec(&format!("CREATE COLLECTION {coll}"))
        .await
        .expect("create collection");
    server
        .exec(&format!(
            "CREATE VECTOR INDEX i1_{coll} ON {coll} METRIC l2 DIM 3"
        ))
        .await
        .expect("create default vector index");
    if named_index {
        server
            .exec(&format!(
                "CREATE VECTOR INDEX i2_{coll} ON {coll} (title_vec) METRIC l2 DIM 4"
            ))
            .await
            .expect("create named vector index");
    }
    for (id, vector) in [("a", "1.0, 0.0, 0.0"), ("b", "0.0, 1.0, 0.0")] {
        server
            .exec(&format!(
                "INSERT INTO {coll} (id, embedding) VALUES ('{id}', ARRAY[{vector}])"
            ))
            .await
            .expect("insert");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_index_beside_the_default_one_keeps_embedding_indexed() {
    let server = TestServer::start().await;
    load(&server, "vnd_alone", false).await;
    load(&server, "vnd_both", true).await;

    assert_eq!(search_ids(&server, "vnd_alone").await, ["a", "b"]);
    assert_eq!(
        search_ids(&server, "vnd_both").await,
        search_ids(&server, "vnd_alone").await,
        "a new row reaches the default index when a named index exists"
    );

    for coll in ["vnd_alone", "vnd_both"] {
        server
            .exec(&format!("DELETE FROM {coll} WHERE id = 'a'"))
            .await
            .expect("delete");
    }
    assert_eq!(search_ids(&server, "vnd_alone").await, ["b"]);
    assert_eq!(
        search_ids(&server, "vnd_both").await,
        ["b"],
        "a deleted row leaves the default index when a named index exists"
    );
}
