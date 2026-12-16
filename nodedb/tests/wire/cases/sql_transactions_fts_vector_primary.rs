// SPDX-License-Identifier: BUSL-1.1

//! In-transaction text search over a vector-primary collection reads the
//! sidecar of a row the transaction staged: the payload column comes back as
//! its value and the staged row matches its text.

use crate::harness::TestServer;

async fn setup(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION vp_tx_fts (id STRING PRIMARY KEY, vec VECTOR(3), owner STRING) \
         WITH (engine='vector', primary='vector', vector_field='vec', dim=3, \
               payload_indexes=['owner'])",
        "CREATE SEARCH INDEX ON vp_tx_fts (owner)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_vector_primary_row_is_found_by_text_match() {
    let server = TestServer::start().await;
    setup(&server).await;
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "INSERT INTO vp_tx_fts (id, vec, owner) \
             VALUES ('r1', ARRAY[1.0, 0.0, 0.0], 'alice')",
        )
        .await
        .expect("staged vector-primary insert");

    let rows = server
        .query_rows("SELECT id FROM vp_tx_fts WHERE text_match(owner, 'alice') ORDER BY id")
        .await
        .expect("text_match inside the transaction");
    let ids: Vec<String> = rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, vec!["r1".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_vector_primary_payload_survives_the_bm25_score_scan() {
    let server = TestServer::start().await;
    setup(&server).await;
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "INSERT INTO vp_tx_fts (id, vec, owner) \
             VALUES ('r1', ARRAY[1.0, 0.0, 0.0], 'alice')",
        )
        .await
        .expect("staged vector-primary insert");

    let rows = server
        .query_named_rows("SELECT id, owner, bm25_score(owner, 'alice') AS s FROM vp_tx_fts")
        .await
        .expect("bm25 score scan inside the transaction");
    assert_eq!(rows.len(), 1, "one staged row: {rows:?}");
    assert_eq!(rows[0].get("id").map(String::as_str), Some("r1"));
    assert_eq!(rows[0].get("owner").map(String::as_str), Some("alice"));
}
