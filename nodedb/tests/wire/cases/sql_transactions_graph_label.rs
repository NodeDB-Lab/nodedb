// SPDX-License-Identifier: BUSL-1.1

//! `GRAPH LABEL` and `GRAPH UNLABEL` stage with the transaction.
//!
//! Inside `BEGIN`, neither write reaches the graph until `COMMIT`.
//! `ROLLBACK` drops both.

use crate::harness::TestServer;

const COLLECTION: &str = "gl_tx";

async fn labeled(server: &TestServer, label: &str) -> Vec<String> {
    let sql = format!("MATCH (a:{label})-[:knows]->(b) IN '{COLLECTION}' RETURN a");
    server
        .query_text(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn start() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        format!("CREATE COLLECTION {COLLECTION} WITH (engine='document_schemaless')"),
        format!("INSERT INTO {COLLECTION} {{ id: 'alice' }}"),
        format!("INSERT INTO {COLLECTION} {{ id: 'bob' }}"),
        format!("GRAPH INSERT EDGE IN '{COLLECTION}' FROM 'alice' TO 'bob' TYPE 'knows'"),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_drops_a_staged_label() {
    let server = start().await;
    server.exec("BEGIN").await.unwrap();
    server
        .exec("GRAPH LABEL 'alice' AS 'Person'")
        .await
        .unwrap();
    server.exec("ROLLBACK").await.unwrap();
    assert!(
        labeled(&server, "Person").await.is_empty(),
        "a rolled-back GRAPH LABEL leaves no label"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_applies_a_staged_label() {
    let server = start().await;
    server.exec("BEGIN").await.unwrap();
    server
        .exec("GRAPH LABEL 'alice' AS 'Person'")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();
    assert_eq!(labeled(&server, "Person").await, vec!["alice".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_drops_a_staged_unlabel() {
    let server = start().await;
    server
        .exec("GRAPH LABEL 'alice' AS 'Person'")
        .await
        .unwrap();
    server.exec("BEGIN").await.unwrap();
    server
        .exec("GRAPH UNLABEL 'alice' AS 'Person'")
        .await
        .unwrap();
    server.exec("ROLLBACK").await.unwrap();
    assert_eq!(
        labeled(&server, "Person").await,
        vec!["alice".to_string()],
        "a rolled-back GRAPH UNLABEL keeps the label"
    );
}
