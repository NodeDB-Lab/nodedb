// SPDX-License-Identifier: BUSL-1.1

//! A MATCH chain with an unnamed middle node is one chain: the second
//! relationship starts at the node the first one reached.

use crate::harness::TestServer;

async fn seed(server: &TestServer) {
    server.exec("CREATE COLLECTION gum").await.unwrap();
    for (src, dst) in [
        ("a", "x"),
        ("a", "y"),
        ("x", "c"),
        ("y", "c"),
        ("c", "e"),
        ("q", "w"),
    ] {
        server
            .exec(&format!(
                "GRAPH INSERT EDGE IN 'gum' FROM '{src}' TO '{dst}' TYPE 'k'"
            ))
            .await
            .unwrap();
    }
}

async fn rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    let mut rows = server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unnamed_middle_node_joins_its_two_relationships() {
    let server = TestServer::start().await;
    seed(&server).await;

    let unnamed = rows(
        &server,
        "MATCH (a)-[:k]->()-[:k]->(c) IN 'gum' WHERE a = 'a' RETURN a, c",
    )
    .await;
    let named = rows(
        &server,
        "MATCH (a)-[:k]->(m)-[:k]->(c) IN 'gum' WHERE a = 'a' RETURN a, c",
    )
    .await;
    assert_eq!(
        unnamed, named,
        "an unnamed middle node reads as a named one"
    );
    assert_eq!(
        unnamed,
        vec![
            vec!["a".to_string(), "c".to_string()],
            vec!["a".to_string(), "c".to_string()],
        ],
        "one row for each middle node, and no node reached from another edge"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unnamed_middle_node_keeps_its_columns_and_hides_its_name() {
    let server = TestServer::start().await;
    seed(&server).await;

    let unprojected = rows(
        &server,
        "MATCH (a)-[:k]->()-[:k]->(c) IN 'gum' WHERE a = 'a'",
    )
    .await;
    assert_eq!(unprojected.len(), 2);
    assert!(
        unprojected.iter().all(|row| row.len() == 2),
        "a row carries a and c only: {unprojected:?}"
    );

    let distinct = rows(
        &server,
        "MATCH (a)-[:k]->()-[:k]->(c) IN 'gum' WHERE a = 'a' RETURN DISTINCT a, c",
    )
    .await;
    assert_eq!(distinct.len(), 1, "DISTINCT merges the two middle nodes");

    let (status, body) = server
        .http_query("MATCH (a)-[:k]->()-[:k]->(c) IN 'gum' WHERE a = 'a'")
        .await;
    assert_eq!(status, 200, "HTTP body: {body}");
    assert!(
        !body.contains("\\u0000"),
        "the compiler's node name never reaches a client: {body}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_unnamed_middle_nodes_in_one_chain_are_two_nodes() {
    let server = TestServer::start().await;
    seed(&server).await;

    let three_hops = rows(
        &server,
        "MATCH (a)-[:k]->()-[:k]->()-[:k]->(e) IN 'gum' WHERE a = 'a' RETURN a, e",
    )
    .await;
    assert_eq!(
        three_hops,
        vec![
            vec!["a".to_string(), "e".to_string()],
            vec!["a".to_string(), "e".to_string()],
        ],
        "a to e through x or through y, c in both"
    );
}
