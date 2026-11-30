// SPDX-License-Identifier: BUSL-1.1

//! A client announce of a collection the server does not hold creates it.
//!
//! A Lite client announces each collection before it pushes deltas. The
//! server answers a fresh name with the collection it created and the
//! collection's incarnation, within the client's answer window.

use std::time::Duration;

use nodedb::control::server::sync::listener::{SyncListenerConfig, start_sync_listener};
use nodedb::control::shutdown::{ShutdownBus, ShutdownWatch};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_test_support::sync_client::{SchemaOutcome, SyncTestClient};
use nodedb_types::collection::CollectionType;
use nodedb_types::hlc::Hlc;
use nodedb_types::id::DatabaseId;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::{PartitionStrategy, PrimaryEngine};

/// The window a Lite client waits for an announce answer.
const ANSWER_WINDOW: Duration = Duration::from_secs(10);

/// The descriptor Lite announces for a fresh CRDT document collection.
fn lite_descriptor(name: &str) -> CollectionDescriptor {
    CollectionDescriptor {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.to_string(),
        collection_type: CollectionType::document(),
        bitemporal: false,
        crdt: true,
        fields: Vec::new(),
        primary: PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: PartitionStrategy::default(),
        declared_primary_key: Vec::new(),
        descriptor_version: 1,
        added_columns: Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lite_announce_of_a_fresh_collection_is_answered_with_it() {
    let server = TestServer::start().await;
    let config = SyncListenerConfig {
        listen_addr: std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
        ..Default::default()
    };
    let (shutdown_bus, _shutdown_handle) =
        ShutdownBus::new(std::sync::Arc::new(ShutdownWatch::new()));
    let state = start_sync_listener(
        config,
        Some(std::sync::Arc::clone(&server.shared)),
        shutdown_bus,
    )
    .await
    .expect("start sync listener");
    let mut client = SyncTestClient::connect_as_lite(state.config.listen_addr, "lite-a", 1)
        .await
        .expect("sync handshake");

    let outcome = tokio::time::timeout(
        ANSWER_WINDOW,
        client.push_collection_schema(lite_descriptor("interop_test"), Hlc::ZERO),
    )
    .await
    .expect("the server answers the announce within the client's window")
    .expect("announce round trip");
    let SchemaOutcome::Held(held) = outcome else {
        panic!("the announce of a fresh collection is refused: {outcome:?}");
    };
    assert_eq!(held.descriptor.name, "interop_test");
    assert!(held.descriptor.crdt);
    assert_ne!(
        held.creation_hlc,
        Hlc::ZERO,
        "the answer carries an incarnation"
    );
}
