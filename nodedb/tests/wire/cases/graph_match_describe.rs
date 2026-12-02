// SPDX-License-Identifier: BUSL-1.1

//! A prepared `MATCH` announces its result columns at Describe. A client reads
//! the `DataRow` messages that follow against that `RowDescription`, and a
//! client that gets `NoData` first rejects the rows.

use crate::harness::TestServer;

async fn seed(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION gmd",
        "INSERT INTO gmd { id: 'a', name: 'Alice' }",
        "INSERT INTO gmd { id: 'b', name: 'Bob' }",
        "INSERT INTO gmd { id: 'c', name: 'Cara' }",
        "GRAPH INSERT EDGE IN 'gmd' FROM 'a' TO 'b' TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'gmd' FROM 'b' TO 'c' TYPE 'knows'",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn described(server: &TestServer, sql: &str) -> Vec<String> {
    let statement = server
        .client
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    statement
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_names_the_return_list_of_a_match() {
    let server = TestServer::start().await;
    seed(&server).await;

    assert_eq!(
        described(
            &server,
            "MATCH (a)-[:knows]->(b) IN 'gmd' RETURN a.id, b.id"
        )
        .await,
        vec!["a.id", "b.id"]
    );
    assert_eq!(
        described(
            &server,
            "MATCH (a)-[:knows]->(b) IN 'gmd' RETURN a.id AS src, b.id AS dst"
        )
        .await,
        vec!["src", "dst"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_names_every_bound_node_when_the_match_has_no_return() {
    let server = TestServer::start().await;
    seed(&server).await;

    assert_eq!(
        described(&server, "MATCH (a)-[:knows]->(b) IN 'gmd'").await,
        vec!["a", "b"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_match_returns_rows_under_its_described_columns() {
    let server = TestServer::start().await;
    seed(&server).await;

    let statement = server
        .client
        .prepare("MATCH (a)-[:knows]->(b) IN 'gmd' RETURN a.id, b.id")
        .await
        .expect("prepare");
    let rows = server
        .client
        .query(&statement, &[])
        .await
        .expect("execute a prepared MATCH");

    let mut pairs: Vec<(String, String)> = rows
        .iter()
        .map(|row| {
            assert_eq!(row.len(), 2, "a row carries the two described columns");
            (row.get::<_, String>(0), row.get::<_, String>(1))
        })
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            ("a".to_string(), "b".to_string()),
            ("b".to_string(), "c".to_string()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placeholder_in_a_match_leaves_the_described_columns_unchanged() {
    let server = TestServer::start().await;
    seed(&server).await;

    let statement = server
        .client
        .prepare("MATCH (a)-[:knows]->(b) IN 'gmd' WHERE a.id = $1 RETURN b.id")
        .await
        .expect("prepare");
    assert_eq!(
        statement
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect::<Vec<_>>(),
        vec!["b.id"]
    );
    let rows = server
        .client
        .query(&statement, &[&"a"])
        .await
        .expect("execute with a bound placeholder");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "b");
}
