// SPDX-License-Identifier: BUSL-1.1

//! A spatial predicate over a key-value collection reads its committed rows
//! at the current state and at a system-time cut, and a transaction block
//! sees its own staged writes under the user key.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::harness::TestServer;

const NEAR: &str =
    "ST_DWithin(loc, '{\"type\":\"Point\",\"coordinates\":[-73.9857,40.7580]}', 5000)";
const NEAR_POINT: &str = "ST_Point(-73.9857, 40.7580)";
const FAR_POINT: &str = "ST_Point(2.3522, 48.8566)";

async fn create(server: &TestServer, collection: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, loc GEOMETRY, name TEXT) \
             WITH (engine='kv')"
        ))
        .await
        .expect("create collection");
}

async fn insert(server: &TestServer, collection: &str, id: &str) {
    server
        .exec(&format!(
            "INSERT INTO {collection} (id, loc, name) VALUES ('{id}', {NEAR_POINT}, '{id}')"
        ))
        .await
        .expect("insert");
}

/// The sorted ids the spatial predicate answers. `scope` is the `AS OF`
/// clause, empty for none.
async fn near_ids(server: &TestServer, collection: &str, scope: &str) -> Vec<String> {
    let mut ids = server
        .query_text(&format!("SELECT id FROM {collection} {scope} WHERE {NEAR}"))
        .await
        .expect("spatial select");
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_autocommit_spatial_read_returns_the_kv_row() {
    let server = TestServer::start().await;
    create(&server, "kvs_auto").await;
    insert(&server, "kvs_auto", "a").await;

    assert_eq!(near_ids(&server, "kvs_auto", "").await, ["a"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spatial_read_in_a_block_returns_the_committed_kv_row() {
    let server = TestServer::start().await;
    create(&server, "kvs_block").await;
    insert(&server, "kvs_block", "a").await;

    server.exec("BEGIN").await.expect("begin");
    assert_eq!(near_ids(&server, "kvs_block", "").await, ["a"]);
    server.exec("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spatial_read_as_of_a_time_returns_the_version_then() {
    let server = TestServer::start().await;
    create(&server, "kvs_asof").await;
    insert(&server, "kvs_asof", "a").await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    let then = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_millis();
    tokio::time::sleep(Duration::from_millis(20)).await;
    server
        .exec("DELETE FROM kvs_asof WHERE id = 'a'")
        .await
        .expect("delete");

    let scope = format!("AS OF SYSTEM TIME {then}");
    assert_eq!(near_ids(&server, "kvs_asof", &scope).await, ["a"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_update_away_replaces_the_committed_kv_row() {
    let server = TestServer::start().await;
    create(&server, "kvs_update").await;
    insert(&server, "kvs_update", "a").await;
    insert(&server, "kvs_update", "b").await;

    server.exec("BEGIN").await.expect("begin");
    server
        .exec(&format!(
            "UPDATE kvs_update SET loc = {FAR_POINT} WHERE id = 'a'"
        ))
        .await
        .expect("staged update");
    assert_eq!(near_ids(&server, "kvs_update", "").await, ["b"]);
    server.exec("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_delete_hides_the_committed_kv_row() {
    let server = TestServer::start().await;
    create(&server, "kvs_delete").await;
    insert(&server, "kvs_delete", "a").await;
    insert(&server, "kvs_delete", "b").await;

    server.exec("BEGIN").await.expect("begin");
    server
        .exec("DELETE FROM kvs_delete WHERE id = 'a'")
        .await
        .expect("staged delete");
    assert_eq!(near_ids(&server, "kvs_delete", "").await, ["b"]);
    server.exec("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_insert_appears_under_its_user_key() {
    let server = TestServer::start().await;
    create(&server, "kvs_insert").await;
    insert(&server, "kvs_insert", "a").await;

    server.exec("BEGIN").await.expect("begin");
    insert(&server, "kvs_insert", "c").await;
    assert_eq!(near_ids(&server, "kvs_insert", "").await, ["a", "c"]);
    server.exec("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_insert_into_an_empty_collection_appears_under_its_user_key() {
    let server = TestServer::start().await;
    create(&server, "kvs_empty").await;

    server.exec("BEGIN").await.expect("begin");
    insert(&server, "kvs_empty", "c").await;
    assert_eq!(near_ids(&server, "kvs_empty", "").await, ["c"]);
    server.exec("ROLLBACK").await.expect("rollback");
}
