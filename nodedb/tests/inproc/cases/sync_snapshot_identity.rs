// SPDX-License-Identifier: BUSL-1.1

//! A shape snapshot row names the same document a row push names.
//!
//! A client lands a snapshot row under its `id` and a row push under its
//! `document_id`. When the two differ, a later push of the row lands a
//! second copy beside the snapshot row. So each snapshot row's `id` is the
//! document identity:
//!
//! 1. The id a row was inserted with, for schemaless, strict, KV and CRDT
//!    collections.
//! 2. The `document_id` of the row's later push, for a minted row and for a
//!    row with a supplied id.
//! 3. The id a native put names, when the put's body holds no identity
//!    column.

use nodedb::data::executor::response_codec::scan_stamped_rows;
use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::protocol::{OpCode, TextFields};
use nodedb_types::sync::wire::RowOp;

use super::sync_push_support::{Harness, collect, subscribe};

/// The ids of the snapshot `collection` answers a fresh subscriber with.
async fn snapshot_ids(h: &Harness, subject: &str, collection: &str) -> Vec<String> {
    let mut ws = h.session(subject, &["readwrite"]).await;
    let snapshot = subscribe(&mut ws, "ids", collection, Vec::new())
        .await
        .expect("the subscriber receives a snapshot");
    let mut ids: Vec<String> = scan_stamped_rows(&snapshot.data)
        .expect("snapshot rows split")
        .into_iter()
        .map(|row| row.id)
        .collect();
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_snapshot_row_is_named_by_its_inserted_id() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_doc").await;
    h.exec("INSERT INTO si_doc (id, v) VALUES ('alpha', 'a')")
        .await;
    h.exec("INSERT INTO si_doc (id, v) VALUES ('beta', 'b')")
        .await;
    assert_eq!(
        snapshot_ids(&h, "si_doc_reader", "si_doc").await,
        vec!["alpha", "beta"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_snapshot_row_is_named_by_its_declared_key() {
    let h = Harness::start().await;
    h.exec(
        "CREATE COLLECTION si_strict (sku STRING PRIMARY KEY, v STRING) \
         WITH (engine='document_strict')",
    )
    .await;
    h.exec("INSERT INTO si_strict (sku, v) VALUES ('S-1', 'a')")
        .await;
    assert_eq!(
        snapshot_ids(&h, "si_strict_reader", "si_strict").await,
        vec!["S-1"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_snapshot_row_is_named_by_its_key() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_kv (key TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await;
    h.exec("INSERT INTO si_kv (key, v) VALUES ('k1', 'a')")
        .await;
    assert_eq!(snapshot_ids(&h, "si_kv_reader", "si_kv").await, vec!["k1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crdt_snapshot_row_is_named_by_its_inserted_id() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_crdt (id TEXT PRIMARY KEY, v TEXT) WITH (crdt='true')")
        .await;
    h.exec("INSERT INTO si_crdt (id, v) VALUES ('c1', 'a')")
        .await;
    assert_eq!(
        snapshot_ids(&h, "si_crdt_reader", "si_crdt").await,
        vec!["c1"]
    );
}

/// Subscribe to `collection`, which holds one row, run `update` on it, and
/// return the snapshot row's id and the update push's `document_id`.
async fn snapshot_then_push(
    h: &Harness,
    subject: &str,
    collection: &str,
    update: &str,
) -> (String, String) {
    let mut ws = h.session(subject, &["readwrite"]).await;
    let snapshot = subscribe(&mut ws, "push", collection, Vec::new())
        .await
        .expect("the subscriber receives a snapshot");
    let rows = scan_stamped_rows(&snapshot.data).expect("snapshot rows split");
    assert_eq!(rows.len(), 1, "the snapshot holds the one row: {rows:?}");
    let snapshot_id = rows[0].id.clone();

    h.exec(update).await;
    let feed = collect(&mut ws, |f| f.pushed_collection(collection)).await;
    let push = feed
        .rows
        .iter()
        .find(|r| r.collection == collection && r.op == RowOp::Upsert)
        .expect("the subscriber receives the updated row");
    (snapshot_id, push.document_id.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_supplied_id_snapshot_row_matches_its_later_push() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_push").await;
    h.exec("INSERT INTO si_push (id, v) VALUES ('r1', 'a')")
        .await;
    let (snapshot_id, pushed_id) = snapshot_then_push(
        &h,
        "si_push_reader",
        "si_push",
        "UPDATE si_push SET v = 'b' WHERE id = 'r1'",
    )
    .await;
    assert_eq!(snapshot_id, "r1");
    assert_eq!(pushed_id, snapshot_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_minted_snapshot_row_matches_its_later_push() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_minted (n INT) WITH (engine='document_schemaless')")
        .await;
    h.exec("INSERT INTO si_minted (n) VALUES (1)").await;
    let (snapshot_id, pushed_id) = snapshot_then_push(
        &h,
        "si_minted_reader",
        "si_minted",
        "UPDATE si_minted SET n = 2 WHERE n = 1",
    )
    .await;
    assert_eq!(pushed_id, snapshot_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_snapshot_row_matches_its_later_push() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_kv_push (key TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await;
    h.exec("INSERT INTO si_kv_push (key, v) VALUES ('k1', 'a')")
        .await;
    let (snapshot_id, pushed_id) = snapshot_then_push(
        &h,
        "si_kv_push_reader",
        "si_kv_push",
        "UPDATE si_kv_push SET v = 'b' WHERE key = 'k1'",
    )
    .await;
    assert_eq!(snapshot_id, "k1");
    assert_eq!(pushed_id, snapshot_id);
}

/// Put document `id` into `collection` over the native protocol. The body
/// holds no identity column.
async fn native_put(h: &Harness, collection: &str, id: &str) {
    let mut stream = open_trust_session(h.server.native_port, "nodedb").await;
    let body = serde_json::json!({ "v": "a" });
    let response = send_request(
        &mut stream,
        2,
        OpCode::PointPut,
        TextFields {
            collection: Some(collection.to_owned()),
            document_id: Some(id.to_owned()),
            data: Some(nodedb_types::json_to_msgpack(&body).expect("encode body")),
            ..Default::default()
        },
    )
    .await;
    assert!(
        response.error.is_none(),
        "native put {collection}/{id}: {:?}",
        response.error
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_schemaless_put_is_named_by_its_document_id() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION si_native").await;
    native_put(&h, "si_native", "n1").await;
    let (snapshot_id, pushed_id) = snapshot_then_push(
        &h,
        "si_native_reader",
        "si_native",
        "UPDATE si_native SET v = 'b' WHERE id = 'n1'",
    )
    .await;
    assert_eq!(snapshot_id, "n1");
    assert_eq!(pushed_id, snapshot_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_strict_put_is_named_by_its_document_id() {
    let h = Harness::start().await;
    h.exec(
        "CREATE COLLECTION si_native_strict (sku STRING PRIMARY KEY, v STRING) \
         WITH (engine='document_strict')",
    )
    .await;
    native_put(&h, "si_native_strict", "n1").await;
    let (snapshot_id, pushed_id) = snapshot_then_push(
        &h,
        "si_native_strict_reader",
        "si_native_strict",
        "UPDATE si_native_strict SET v = 'b' WHERE sku = 'n1'",
    )
    .await;
    assert_eq!(snapshot_id, "n1");
    assert_eq!(pushed_id, snapshot_id);
}
