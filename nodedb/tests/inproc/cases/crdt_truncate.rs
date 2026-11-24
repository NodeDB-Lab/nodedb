// SPDX-License-Identifier: BUSL-1.1

//! `TRUNCATE` on a `crdt = true` collection empties its Loro document.
//!
//! A CRDT collection's rows live in its Loro document, and the sparse store
//! holds their projection. The truncate removes each row from both. A later
//! partial write of a truncated id then starts from no row, so no truncated
//! field returns. Each test truncates a plain and a bitemporal collection.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::protocol::{OpCode, TextFields};
use nodedb_types::sync::wire::RowOp;

use super::sync_push_support::{Harness, collect, subscribe};

const PLAIN: &str = "trunc_crdt_plain";
const BITEMPORAL: &str = "trunc_crdt_bt";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64
}

async fn exec(server: &TestServer, statement: &str) {
    server
        .exec(statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
}

/// Create the plain and the bitemporal CRDT collection.
async fn create_collections(server: &TestServer) {
    for (name, extra) in [(PLAIN, ""), (BITEMPORAL, ", bitemporal=true")] {
        exec(
            server,
            &format!(
                "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, email TEXT, note TEXT) \
                 WITH (crdt='true'{extra})"
            ),
        )
        .await;
    }
}

/// Insert `r1` and `r2`, each with the note `stale`.
async fn seed(server: &TestServer, collection: &str) {
    for id in ["r1", "r2"] {
        exec(
            server,
            &format!(
                "INSERT INTO {collection} (id, email, note) \
                 VALUES ('{id}', '{id}@x.io', 'stale')"
            ),
        )
        .await;
    }
}

async fn ids(server: &TestServer, collection: &str, scope: &str) -> Vec<String> {
    let mut ids = server
        .query_text(&format!("SELECT id FROM {collection} {scope}"))
        .await
        .unwrap_or_else(|e| panic!("read {collection} {scope}: {e}"));
    ids.sort();
    ids
}

/// Whether the collection's Loro document holds row `id`.
async fn loro_holds(server: &TestServer, collection: &str, id: &str) -> bool {
    match server
        .query_text(&format!("SELECT crdt_state('{collection}', '{id}')"))
        .await
    {
        Ok(rows) => rows.iter().any(|row| !row.is_empty() && row != "null"),
        Err(_) => false,
    }
}

/// The CRDT state no longer holds a truncated row. A partial write of a
/// truncated id starts from no row, so no truncated field returns.
async fn assert_no_stale_row(server: &TestServer, collection: &str) {
    for id in ["r1", "r2"] {
        assert!(
            !loro_holds(server, collection, id).await,
            "{collection}: the Loro document still holds {id}"
        );
    }
    exec(
        server,
        &format!("UPDATE {collection} SET email = 'new@x.io' WHERE id = 'r1'"),
    )
    .await;
    let notes = server
        .query_text(&format!("SELECT note FROM {collection}"))
        .await
        .unwrap_or_else(|e| panic!("read {collection} notes: {e}"));
    assert!(
        !notes.iter().any(|note| note == "stale"),
        "{collection}: a truncated field came back: {notes:?}"
    );
}

/// TRUNCATE empties the projection and the Loro document. A later INSERT
/// of another id reads back alone. A bitemporal read before the TRUNCATE
/// still returns the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncate_empties_the_loro_document_of_every_crdt_collection() {
    let server = TestServer::start().await;
    create_collections(&server).await;
    for collection in [PLAIN, BITEMPORAL] {
        seed(&server, collection).await;
        assert!(loro_holds(&server, collection, "r1").await, "{collection}");

        tokio::time::sleep(Duration::from_millis(20)).await;
        let before = now_ms();
        tokio::time::sleep(Duration::from_millis(20)).await;

        exec(&server, &format!("TRUNCATE {collection}")).await;
        assert!(
            ids(&server, collection, "").await.is_empty(),
            "{collection}"
        );

        exec(
            &server,
            &format!("INSERT INTO {collection} (id, email) VALUES ('r3', 'r3@x.io')"),
        )
        .await;
        assert_eq!(ids(&server, collection, "").await, ["r3"], "{collection}");

        if collection == BITEMPORAL {
            assert_eq!(
                ids(&server, collection, &format!("AS OF SYSTEM TIME {before}")).await,
                ["r1", "r2"],
                "a read before the TRUNCATE returns the rows"
            );
        }
        assert_no_stale_row(&server, collection).await;
    }
}

/// The TRUNCATE rides the WAL, so a restart replays it. The rows stay gone
/// from the projection and from the Loro document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_replays_the_truncate() {
    let server = TestServer::start().await;
    create_collections(&server).await;
    for collection in [PLAIN, BITEMPORAL] {
        seed(&server, collection).await;
        exec(&server, &format!("TRUNCATE {collection}")).await;
    }

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    for collection in [PLAIN, BITEMPORAL] {
        assert!(
            ids(&server, collection, "").await.is_empty(),
            "{collection}: a truncated row is back after the restart"
        );
        assert_no_stale_row(&server, collection).await;
    }
}

/// The native `DocumentTruncate` op empties the Loro document as SQL does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_truncate_empties_the_loro_document() {
    let server = TestServer::start().await;
    create_collections(&server).await;
    let mut stream = open_trust_session(server.native_port, "nodedb").await;
    for (seq, collection) in (2..).zip([PLAIN, BITEMPORAL]) {
        seed(&server, collection).await;
        let response = send_request(
            &mut stream,
            seq,
            OpCode::DocumentTruncate,
            TextFields {
                collection: Some(collection.to_string()),
                ..Default::default()
            },
        )
        .await;
        assert!(
            response.error.is_none(),
            "{collection}: native truncate: {:?}",
            response.error
        );
        assert!(
            ids(&server, collection, "").await.is_empty(),
            "{collection}"
        );
        assert_no_stale_row(&server, collection).await;
    }
}

/// A sync subscriber receives a delete for every truncated row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sync_subscriber_receives_a_delete_per_truncated_row() {
    let h = Harness::start().await;
    create_collections(&h.server).await;
    for collection in [PLAIN, BITEMPORAL] {
        let mut ws = h
            .session(&format!("{collection}_reader"), &["readwrite"])
            .await;
        assert!(
            subscribe(&mut ws, collection, collection, Vec::new())
                .await
                .is_some(),
            "{collection}: subscribe"
        );
        seed(&h.server, collection).await;
        h.exec(&format!("TRUNCATE {collection}")).await;

        let deleted = |feed: &super::sync_push_support::Feed| {
            ["r1", "r2"]
                .iter()
                .all(|id| feed.has_row(collection, id, RowOp::Delete))
        };
        let feed = collect(&mut ws, deleted).await;
        assert!(
            deleted(&feed),
            "{collection}: a delete for each truncated row, got {:?}",
            feed.rows
                .iter()
                .map(|row| (&row.document_id, &row.op))
                .collect::<Vec<_>>()
        );
    }
}
