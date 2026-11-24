// SPDX-License-Identifier: BUSL-1.1

//! A row Origin sends to a sync subscriber carries the stored valid interval
//! of the version it reflects.
//!
//! A document body holds no valid interval, so the interval rides beside
//! the body:
//!
//! 1. A live row push after an INSERT that names `[100, 200)` carries those
//!    bounds.
//! 2. A shape snapshot row carries its current version's bounds.
//! 3. A row of a collection that is not bitemporal is valid for all time.

use nodedb::data::executor::response_codec::scan_stamped_rows;
use nodedb_types::sync::wire::RowOp;

use super::sync_push_support::{Harness, collect, subscribe};

const ALL_TIME: (i64, i64) = (i64::MIN, i64::MAX);

async fn create_bitemporal(h: &Harness, collection: &str) {
    h.exec(&format!(
        "CREATE COLLECTION {collection} (id STRING PRIMARY KEY, v STRING) \
         WITH (engine='document_schemaless', bitemporal=true)"
    ))
    .await;
}

async fn insert_interval(h: &Harness, collection: &str, id: &str) {
    h.exec(&format!(
        "INSERT INTO {collection} (id, v, _ts_valid_from, _ts_valid_until) \
         VALUES ('{id}', 'a', 100, 200)"
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_row_push_carries_the_written_interval() {
    let h = Harness::start().await;
    create_bitemporal(&h, "vt_push_live").await;
    let mut ws = h.session("vt_push_live_reader", &["readwrite"]).await;
    assert!(
        subscribe(&mut ws, "live", "vt_push_live", Vec::new())
            .await
            .is_some()
    );

    insert_interval(&h, "vt_push_live", "r1").await;

    let feed = collect(&mut ws, |f| f.pushed_document("r1")).await;
    let push = feed
        .rows
        .iter()
        .find(|r| r.document_id == "r1" && r.op == RowOp::Upsert)
        .expect("the subscriber receives the inserted row");
    assert_eq!((push.valid_from_ms, push.valid_until_ms), (100, 200));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_row_carries_its_stored_interval() {
    let h = Harness::start().await;
    create_bitemporal(&h, "vt_push_snapshot").await;
    insert_interval(&h, "vt_push_snapshot", "r1").await;
    let mut ws = h.session("vt_push_snapshot_reader", &["readwrite"]).await;

    let snapshot = subscribe(&mut ws, "snap", "vt_push_snapshot", Vec::new())
        .await
        .expect("the subscriber receives a snapshot");
    let rows = scan_stamped_rows(&snapshot.data).expect("snapshot rows carry their bounds");
    assert_eq!(rows.len(), 1, "the snapshot holds the one row: {rows:?}");
    assert_eq!((rows[0].valid_from_ms, rows[0].valid_until_ms), (100, 200));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_without_valid_time_is_valid_for_all_time() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION vt_push_plain").await;
    h.exec("INSERT INTO vt_push_plain (id, v) VALUES ('before', 'a')")
        .await;
    let mut ws = h.session("vt_push_plain_reader", &["readwrite"]).await;
    let snapshot = subscribe(&mut ws, "plain", "vt_push_plain", Vec::new())
        .await
        .expect("the subscriber receives a snapshot");
    let rows = scan_stamped_rows(&snapshot.data).expect("snapshot rows carry their bounds");
    assert!(!rows.is_empty(), "the snapshot holds the inserted row");
    for row in &rows {
        assert_eq!((row.valid_from_ms, row.valid_until_ms), ALL_TIME);
    }

    h.exec("INSERT INTO vt_push_plain (id, v) VALUES ('after', 'b')")
        .await;
    let feed = collect(&mut ws, |f| f.pushed_document("after")).await;
    let push = feed
        .rows
        .iter()
        .find(|r| r.document_id == "after")
        .expect("the subscriber receives the inserted row");
    assert_eq!((push.valid_from_ms, push.valid_until_ms), ALL_TIME);
}
