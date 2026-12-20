// SPDX-License-Identifier: BUSL-1.1

//! A synced CRDT row reads back under the document id its delta names.
//!
//! A Lite client keys a document by its document id and does not repeat the
//! id inside the row's fields. The sparse projection stores the row under
//! its surrogate, so the stored body must carry the document id under the
//! collection's identity column: the declared key, else `id`. SQL, shape
//! snapshots and CDC then all name the row by the id the client wrote.
//!
//! A row whose body already names an identity keeps that field as the
//! client wrote it.
//!
//! These collections declare no columns, as a Lite schema announce creates
//! them. A collection that declares its key as a column judges that column
//! NOT NULL on the delta's row, before the row is materialized.

use std::sync::Arc;

use loro::LoroValue;

use nodedb::control::server::sync::listener::{SyncListenerConfig, start_sync_listener};
use nodedb::control::shutdown::{ShutdownBus, ShutdownWatch};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_test_support::sync_client::{DeltaOutcome, SyncTestClient};

/// A bitemporal CRDT collection with no declared columns.
const LITE: &str = "lite_docs";
/// A plain CRDT collection with no declared columns.
const PLAIN: &str = "lite_plain_docs";

/// A server with [`LITE`] and [`PLAIN`].
async fn identity_server() -> TestServer {
    let server = TestServer::start().await;
    for ddl in [
        format!("CREATE COLLECTION {LITE} WITH (crdt='true', bitemporal=true)"),
        format!("CREATE COLLECTION {PLAIN} WITH (crdt='true')"),
    ] {
        server
            .exec(&ddl)
            .await
            .unwrap_or_else(|e| panic!("{ddl}: {e}"));
    }
    server
}

/// A sync listener on `server` and a client connected to it. The returned
/// bus stops the listener.
async fn connect(server: &TestServer) -> (SyncTestClient, ShutdownBus) {
    let (shutdown_bus, _shutdown_handle) = ShutdownBus::new(Arc::new(ShutdownWatch::new()));
    let listener = start_sync_listener(
        SyncListenerConfig {
            listen_addr: std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
            ..Default::default()
        },
        Some(Arc::clone(&server.shared)),
        shutdown_bus.clone(),
    )
    .await
    .expect("start sync listener");
    let client = SyncTestClient::connect(listener.config.listen_addr)
        .await
        .expect("sync handshake");
    (client, shutdown_bus)
}

/// The delta that writes row `row` of `collection` with `fields` only, as a
/// Lite `document_put` does: the row id is the map key, not a field.
fn lite_delta(peer: u64, collection: &str, row: &str, fields: &[(&str, &str)]) -> Vec<u8> {
    let doc = loro::LoroDoc::new();
    doc.set_peer_id(peer).expect("peer id");
    let map = doc
        .get_map(collection)
        .insert_container(row, loro::LoroMap::new())
        .expect("row container");
    for (name, value) in fields {
        map.insert(name, LoroValue::String((*value).into()))
            .expect("field");
    }
    doc.commit();
    doc.export(loro::ExportMode::Snapshot)
        .expect("export snapshot")
}

async fn push_acked(
    client: &mut SyncTestClient,
    peer: u64,
    collection: &str,
    row: &str,
    fields: &[(&str, &str)],
) {
    let outcome = client
        .push_delta(
            collection,
            row,
            peer,
            1,
            lite_delta(peer, collection, row, fields),
        )
        .await
        .unwrap_or_else(|e| panic!("{collection}/{row}: push: {e}"));
    assert!(
        matches!(outcome, DeltaOutcome::Ack(_)),
        "{collection}/{row}: {outcome:?}"
    );
}

/// Each row's columns, joined by a tab.
async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_text_joined(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A synced row with no `id` field reads back under its document id, and a
/// predicate on that id finds it, on every schemaless CRDT collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_synced_row_without_an_id_field_reads_back_under_its_document_id() {
    let server = identity_server().await;
    let (mut client, _bus) = connect(&server).await;
    for (peer, collection) in (301..).zip([LITE, PLAIN]) {
        push_acked(
            &mut client,
            peer,
            collection,
            "doc-1",
            &[("email", "a@example.com")],
        )
        .await;
        assert_eq!(
            rows(&server, &format!("SELECT id FROM {collection}")).await,
            ["doc-1"],
            "{collection}: SELECT id"
        );
        assert_eq!(
            rows(
                &server,
                &format!("SELECT email FROM {collection} WHERE id = 'doc-1'")
            )
            .await,
            ["a@example.com"],
            "{collection}: WHERE id = 'doc-1'"
        );
    }
}

/// A SQL UPDATE of a synced row finds it by its document id, and the row
/// keeps that identity afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sql_update_of_a_synced_row_keeps_its_document_id() {
    let server = identity_server().await;
    let (mut client, _bus) = connect(&server).await;
    push_acked(
        &mut client,
        321,
        PLAIN,
        "doc-2",
        &[("email", "old@example.com")],
    )
    .await;
    server
        .exec(&format!(
            "UPDATE {PLAIN} SET email = 'new@example.com' WHERE id = 'doc-2'"
        ))
        .await
        .expect("update");
    assert_eq!(
        rows(&server, &format!("SELECT id, email FROM {PLAIN}")).await,
        ["doc-2\tnew@example.com"]
    );
}

/// A row whose body names another `id` keeps the client's field unchanged:
/// the delta is acknowledged and the row reads back under the body's `id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_synced_body_naming_another_id_keeps_the_clients_field() {
    let server = identity_server().await;
    let (mut client, _bus) = connect(&server).await;
    push_acked(
        &mut client,
        331,
        LITE,
        "doc-3",
        &[("id", "client-id"), ("email", "c@example.com")],
    )
    .await;
    assert_eq!(
        rows(&server, &format!("SELECT id, email FROM {LITE}")).await,
        ["client-id\tc@example.com"]
    );
}

/// A restart replays the synced row from the WAL under its document id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_synced_row_keeps_its_document_id_across_a_restart() {
    let server = identity_server().await;
    let (mut client, bus) = connect(&server).await;
    push_acked(
        &mut client,
        341,
        LITE,
        "doc-4",
        &[("email", "d@example.com")],
    )
    .await;

    // The sync listener holds the server state. It stops before the restart
    // so the data directory reopens.
    drop(client);
    let _ = bus.initiate().await;
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    assert_eq!(
        rows(
            &server,
            &format!("SELECT id FROM {LITE} WHERE id = 'doc-4'")
        )
        .await,
        ["doc-4"]
    );
}
