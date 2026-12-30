// SPDX-License-Identifier: BUSL-1.1

//! A streaming materialized view shares one namespace with collections,
//! materialized views and arrays.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streaming_view_and_another_relation_never_share_a_name() {
    let server = TestServer::start().await;
    let array = |name: &str| {
        format!("CREATE ARRAY {name} DIMS (x INT64 [0..9]) ATTRS (v INT64) TILE_EXTENTS (10)")
    };
    let view = |name: &str| {
        format!(
            "CREATE MATERIALIZED VIEW {name} STREAMING AS \
             SELECT g, count(*) FROM changes GROUP BY g"
        )
    };
    let collection = |name: &str| {
        format!(
            "CREATE COLLECTION {name} (id INT PRIMARY KEY, g TEXT) WITH (engine='document_strict')"
        )
    };
    for sql in [
        collection("source"),
        "CREATE CHANGE STREAM changes ON source".to_string(),
        array("cells"),
        view("live"),
    ] {
        server.exec(&sql).await.expect(&sql);
    }
    for refused in [
        array("live"),
        collection("live"),
        "CREATE MATERIALIZED VIEW live ON source AS SELECT id FROM source".to_string(),
        view("cells"),
        view("source"),
    ] {
        server.expect_error(&refused, "already exists").await;
    }
    server
        .exec("CREATE MATERIALIZED VIEW IF NOT EXISTS live STREAMING AS SELECT g, count(*) FROM changes GROUP BY g")
        .await
        .expect("the view itself is found");
}
