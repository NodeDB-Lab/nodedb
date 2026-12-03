// SPDX-License-Identifier: BUSL-1.1

//! A MATCH reads node properties on a server with several data plane cores.
//!
//! The documents of a collection live on one core. The edges of its graph live
//! on the cores that own their nodes. A property read must return the stored
//! value however the two are placed.

use crate::harness::TestServer;

const CORES: usize = 4;
const NODES: usize = 13;

fn node(i: usize) -> String {
    format!("n{i:02}")
}

/// `NODES` documents `{id, tag, n}` joined by a chain of `knows` edges.
async fn seed(server: &TestServer) {
    server.exec("CREATE COLLECTION mcp").await.unwrap();
    for i in 0..NODES {
        server
            .exec(&format!(
                "INSERT INTO mcp {{ id: '{}', tag: 't_{}', n: {i} }}",
                node(i),
                node(i)
            ))
            .await
            .unwrap();
    }
    for i in 0..NODES - 1 {
        server
            .exec(&format!(
                "GRAPH INSERT EDGE IN 'mcp' FROM '{}' TO '{}' TYPE 'knows'",
                node(i),
                node(i + 1)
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
async fn a_property_projection_returns_the_stored_value_of_every_match() {
    let server = TestServer::start_multicores(CORES).await;
    seed(&server).await;

    let got = rows(
        &server,
        "MATCH (a)-[:knows]->(b) IN 'mcp' RETURN a, b, a.tag, b.tag",
    )
    .await;
    let want: Vec<Vec<String>> = (0..NODES - 1)
        .map(|i| {
            vec![
                node(i),
                node(i + 1),
                format!("t_{}", node(i)),
                format!("t_{}", node(i + 1)),
            ]
        })
        .collect();
    assert_eq!(got, want, "one row per match, every value present");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_property_alone_projects_one_row_per_match() {
    let server = TestServer::start_multicores(CORES).await;
    seed(&server).await;

    let got = rows(&server, "MATCH (a)-[:knows]->(b) IN 'mcp' RETURN a.tag").await;
    let want: Vec<Vec<String>> = (0..NODES - 1)
        .map(|i| vec![format!("t_{}", node(i))])
        .collect();
    assert_eq!(got, want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_where_on_a_property_keeps_exactly_the_matching_rows() {
    let server = TestServer::start_multicores(CORES).await;
    seed(&server).await;

    let got = rows(
        &server,
        "MATCH (a)-[:knows]->(b) IN 'mcp' WHERE a.n >= 6 RETURN a, b",
    )
    .await;
    let want: Vec<Vec<String>> = (6..NODES - 1).map(|i| vec![node(i), node(i + 1)]).collect();
    assert_eq!(got, want);

    let by_tag = rows(
        &server,
        "MATCH (a)-[:knows]->(b) IN 'mcp' WHERE b.tag = 't_n09' RETURN a, b",
    )
    .await;
    assert_eq!(by_tag, vec![vec![node(8), node(9)]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_and_limit_on_a_property_cut_the_merged_rows() {
    let server = TestServer::start_multicores(CORES).await;
    seed(&server).await;

    let got = server
        .query_rows("MATCH (a)-[:knows]->(b) IN 'mcp' RETURN a.tag ORDER BY a.tag DESC LIMIT 3")
        .await
        .unwrap();
    assert_eq!(
        got,
        vec![
            vec!["t_n11".to_string()],
            vec!["t_n10".to_string()],
            vec!["t_n09".to_string()],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_match_that_reads_no_property_is_unchanged() {
    let server = TestServer::start_multicores(CORES).await;
    seed(&server).await;

    let got = rows(&server, "MATCH (a)-[:knows]->(b) IN 'mcp' RETURN a, b").await;
    let want: Vec<Vec<String>> = (0..NODES - 1).map(|i| vec![node(i), node(i + 1)]).collect();
    assert_eq!(got, want);
}
