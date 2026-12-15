// SPDX-License-Identifier: BUSL-1.1

//! Each document that carries `_from`, `_to` and `_type` owns one implicit
//! edge. Two documents with the same triple give two edges. A document delete
//! removes only its own edge and never an explicit edge with the same
//! endpoints. The `_doc:` edge ID prefix is reserved for document edges.

use crate::harness::TestServer;

const MATCH_IDS: &str = "MATCH (a)-[r:k]->(b) IN 'g' RETURN id(r)";

async fn setup() -> TestServer {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION g").await.expect("create g");
    srv
}

async fn insert_doc(srv: &TestServer, id: &str) {
    let sql = format!("INSERT INTO g {{ id: '{id}', _from: 'a', _to: 'b', _type: 'k' }}");
    srv.exec(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn edge_ids(srv: &TestServer) -> Vec<String> {
    let mut ids: Vec<String> = srv
        .query_rows(MATCH_IDS)
        .await
        .unwrap_or_else(|e| panic!("{MATCH_IDS}: {e}"))
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_documents_with_one_triple_give_two_edges() {
    let srv = setup().await;
    insert_doc(&srv, "d1").await;
    insert_doc(&srv, "d2").await;

    let ids = edge_ids(&srv).await;
    assert_eq!(ids.len(), 2, "one edge per document: {ids:?}");
    assert_ne!(ids[0], ids[1], "the edge IDs differ: {ids:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_one_document_keeps_the_edge_of_the_other() {
    let srv = setup().await;
    insert_doc(&srv, "d1").await;
    insert_doc(&srv, "d2").await;

    srv.exec("DELETE FROM g WHERE id = 'd1'")
        .await
        .expect("delete d1");
    assert_eq!(edge_ids(&srv).await.len(), 1, "the edge of d2 stays");

    srv.exec("DELETE FROM g WHERE id = 'd2'")
        .await
        .expect("delete d2");
    assert!(edge_ids(&srv).await.is_empty(), "no edge is left");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_delete_keeps_an_explicit_edge_with_the_same_endpoints() {
    let srv = setup().await;
    insert_doc(&srv, "d1").await;
    srv.exec("GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k'")
        .await
        .expect("explicit edge");
    assert_eq!(edge_ids(&srv).await.len(), 2, "document and explicit edge");

    srv.exec("DELETE FROM g WHERE id = 'd1'")
        .await
        .expect("delete d1");
    assert_eq!(
        edge_ids(&srv).await,
        vec![String::new()],
        "the explicit edge keeps its empty ID"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_explicit_edge_id_with_the_document_prefix_is_refused() {
    let srv = setup().await;

    srv.expect_error(
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' ID '_doc:5'",
        "SQLSTATE 42601",
    )
    .await;
    assert!(
        edge_ids(&srv).await.is_empty(),
        "the refused edge is absent"
    );
}
