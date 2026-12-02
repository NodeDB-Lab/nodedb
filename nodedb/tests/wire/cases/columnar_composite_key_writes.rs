// SPDX-License-Identifier: BUSL-1.1

//! Writes on a columnar collection whose primary key spans two columns.
//!
//! The catalog records every declared key column. A row is unique on all of
//! them, every key column is NOT NULL, and a write shape that keys a row by
//! one column refuses the collection rather than keying it by the first.

use crate::harness::TestServer;

async fn create(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {name} (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
             WITH (engine='columnar')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {name}: {e}"));
    server
        .exec(&format!(
            "INSERT INTO {name} (region, id, x) VALUES ('eu', 1, 10), ('eu', 2, 20)"
        ))
        .await
        .unwrap_or_else(|e| panic!("seed {name}: {e}"));
}

async fn rows(server: &TestServer, name: &str) -> Vec<String> {
    server
        .query_text_joined(&format!(
            "SELECT region, id, x FROM {name} ORDER BY region, id"
        ))
        .await
        .unwrap_or_else(|e| panic!("select {name}: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_sharing_one_key_column_are_distinct_and_the_full_key_is_unique() {
    let server = TestServer::start().await;
    create(&server, "cckw_unique").await;

    let duplicate = server
        .exec("INSERT INTO cckw_unique (region, id, x) VALUES ('eu', 1, 99)")
        .await;
    assert!(
        duplicate.is_err_and(|e| e.contains("23505")),
        "the full key (eu,1) repeats"
    );
    assert_eq!(
        rows(&server, "cckw_unique").await,
        vec!["eu\t1\t10", "eu\t2\t20"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_key_column_is_not_null() {
    let server = TestServer::start().await;
    create(&server, "cckw_null").await;

    let omitted = server
        .exec("INSERT INTO cckw_null (region, x) VALUES ('us', 5)")
        .await;
    assert!(omitted.is_err(), "the second key column is omitted");
    let nulled = server
        .exec("UPDATE cckw_null SET id = NULL WHERE region = 'eu' AND id = 1")
        .await;
    assert!(
        nulled.is_err_and(|e| e.contains("'id'")),
        "the second key column cannot be set to NULL"
    );
    assert_eq!(
        rows(&server, "cckw_null").await,
        vec!["eu\t1\t10", "eu\t2\t20"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_and_update_from_refuse_a_composite_key_target() {
    let server = TestServer::start().await;
    create(&server, "cckw_target").await;
    server
        .exec("CREATE COLLECTION cckw_src (id TEXT PRIMARY KEY, region TEXT, x INT)")
        .await
        .expect("create source");
    server
        .exec("INSERT INTO cckw_src (id, region, x) VALUES ('s1', 'eu', 7)")
        .await
        .expect("seed source");

    let merge = server
        .exec(
            "MERGE INTO cckw_target t USING cckw_src s ON t.region = s.region \
             WHEN MATCHED THEN UPDATE SET x = s.x",
        )
        .await;
    assert!(merge.is_err(), "MERGE keys its target by one column");
    let update_from = server
        .exec(
            "UPDATE cckw_target SET x = s.x FROM cckw_src s \
             WHERE cckw_target.region = s.region",
        )
        .await;
    assert!(
        update_from.is_err(),
        "UPDATE ... FROM keys its target by one column"
    );
    assert_eq!(
        rows(&server, "cckw_target").await,
        vec!["eu\t1\t10", "eu\t2\t20"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_composite_key_is_refused_on_a_document_collection() {
    let server = TestServer::start().await;
    let created = server
        .exec("CREATE COLLECTION cckw_doc (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT)")
        .await;
    assert!(
        created.is_err_and(|e| e.contains("composite PRIMARY KEY")),
        "a document collection keys a row by one column"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn convert_refuses_a_composite_key_collection() {
    let server = TestServer::start().await;
    create(&server, "cckw_convert").await;
    let converted = server
        .exec("CONVERT COLLECTION cckw_convert TO document_schemaless")
        .await;
    assert!(
        converted.is_err_and(|e| e.contains("composite PRIMARY KEY")),
        "a document key is one column"
    );
    assert_eq!(
        rows(&server, "cckw_convert").await,
        vec!["eu\t1\t10", "eu\t2\t20"]
    );
}
