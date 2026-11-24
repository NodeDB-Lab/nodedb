// SPDX-License-Identifier: BUSL-1.1

//! Interval-only sync deltas: a valid-time change with no field change.
//!
//! An edge client that moves a row's interval without changing a field has
//! no Loro operation to send. It pushes an interval-only delta instead: no
//! delta bytes, the new bounds in the envelope, and the interval-only flag.
//! Origin writes a new version of the existing row with its current body
//! and the new interval. `AS OF VALID TIME t` then reads that version.

use nodedb::control::server::sync::listener::{SyncListenerConfig, start_sync_listener};
use nodedb::control::shutdown::{ShutdownBus, ShutdownWatch};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_test_support::sync_client::{DeltaOutcome, SyncTestClient};
use nodedb_types::sync::compensation::CompensationHint;

use super::bitemporal_crdt_sync::{BITEMPORAL, PLAIN, PeerDoc, crdt_server, email, sync_fixture};

/// The ids `AS OF VALID TIME at` reads from `collection`.
async fn ids_valid_at(server: &TestServer, collection: &str, at: i64) -> Vec<String> {
    let mut ids = server
        .query_text(&format!(
            "SELECT id FROM {collection} AS OF VALID TIME {at}"
        ))
        .await
        .unwrap_or_else(|e| panic!("valid-time read of {collection} at {at}: {e}"));
    ids.sort();
    ids
}

/// How many versions of `row` the audit read of `collection` holds.
async fn version_count(server: &TestServer, collection: &str, row: &str) -> usize {
    server
        .query_text(&format!(
            "SELECT id FROM {collection} AS OF SYSTEM TIME NULL WHERE id = '{row}'"
        ))
        .await
        .unwrap_or_else(|e| panic!("audit read of {collection}/{row}: {e}"))
        .len()
}

/// Write `row` with a regular delta. A bitemporal row is valid over
/// `[100, 200)`. A plain row names no interval.
async fn seed(client: &mut SyncTestClient, collection: &str, row: &str, peer: u64) {
    let delta = PeerDoc::new(peer).write(collection, row, &[email(&format!("{row}@x.io"))]);
    let valid_time = if collection == BITEMPORAL {
        (Some(100), Some(200))
    } else {
        (None, None)
    };
    let outcome = client
        .push_delta_with_valid_time(collection, row, (peer, 1), delta, valid_time)
        .await
        .expect("push seed delta");
    assert!(matches!(outcome, DeltaOutcome::Ack(_)), "{outcome:?}");
}

/// The `Custom` constraint a refused interval-only delta names.
fn refused_constraint(outcome: DeltaOutcome) -> String {
    match outcome {
        DeltaOutcome::Reject(reject) => match reject.compensation {
            Some(CompensationHint::Custom { constraint, .. }) => constraint,
            Some(CompensationHint::SchemaViolation { field, .. }) => field,
            other => panic!("expected a typed reject, got {other:?}"),
        },
        DeltaOutcome::Ack(ack) => panic!("an invalid interval-only delta applied: {ack:?}"),
    }
}

/// An interval-only delta moves the row's interval and keeps its body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interval_only_delta_moves_the_rows_interval() {
    let (server, mut client) = sync_fixture().await;
    seed(&mut client, BITEMPORAL, "moved", 101).await;
    assert!(ids_valid_at(&server, BITEMPORAL, 250).await.is_empty());

    let outcome = client
        .push_interval_only(BITEMPORAL, "moved", (101, 2), (Some(100), Some(300)))
        .await
        .expect("push interval-only delta");
    assert!(matches!(outcome, DeltaOutcome::Ack(_)), "{outcome:?}");

    assert_eq!(ids_valid_at(&server, BITEMPORAL, 250).await, ["moved"]);
    assert!(ids_valid_at(&server, BITEMPORAL, 350).await.is_empty());
    let body = server
        .query_text(&format!(
            "SELECT email FROM {BITEMPORAL} AS OF VALID TIME 250 WHERE id = 'moved'"
        ))
        .await
        .expect("valid-time read");
    assert_eq!(body, ["moved@x.io"], "the new version keeps the row's body");
}

/// A missing row, a collection without valid time, and a delta that names
/// no bound are each refused with a typed reject.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_interval_only_delta_is_a_typed_reject() {
    let (server, mut client) = sync_fixture().await;
    seed(&mut client, PLAIN, "plain", 102).await;
    seed(&mut client, BITEMPORAL, "unbounded", 103).await;

    let missing = client
        .push_interval_only(BITEMPORAL, "missing", (104, 1), (Some(100), Some(300)))
        .await
        .expect("push for a missing row");
    assert_eq!(refused_constraint(missing), CompensationHint::INTERVAL_ONLY);

    let plain = client
        .push_interval_only(PLAIN, "plain", (102, 2), (Some(100), Some(300)))
        .await
        .expect("push for a plain collection");
    assert_eq!(refused_constraint(plain), "_ts_valid_from");

    let unbounded = client
        .push_interval_only(BITEMPORAL, "unbounded", (103, 2), (None, None))
        .await
        .expect("push with no bound");
    assert_eq!(
        refused_constraint(unbounded),
        CompensationHint::INTERVAL_ONLY
    );

    let missing_ids = server
        .query_text(&format!("SELECT id FROM {BITEMPORAL} WHERE id = 'missing'"))
        .await
        .expect("read missing row");
    assert!(missing_ids.is_empty(), "a refused delta created its row");
    assert!(
        !ids_valid_at(&server, BITEMPORAL, 250)
            .await
            .contains(&"unbounded".to_string()),
        "a refused delta moved the row's interval"
    );
}

/// The interval-only flag rides the WAL record, so a restart replays the
/// moved interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interval_only_change_survives_a_restart() {
    let server = crdt_server().await;
    let (shutdown_bus, _shutdown_handle) =
        ShutdownBus::new(std::sync::Arc::new(ShutdownWatch::new()));
    let listener = start_sync_listener(
        SyncListenerConfig {
            listen_addr: std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
            ..Default::default()
        },
        Some(std::sync::Arc::clone(&server.shared)),
        shutdown_bus.clone(),
    )
    .await
    .expect("start sync listener");
    let mut client = SyncTestClient::connect(listener.config.listen_addr)
        .await
        .expect("sync handshake");
    seed(&mut client, BITEMPORAL, "kept", 105).await;
    let outcome = client
        .push_interval_only(BITEMPORAL, "kept", (105, 2), (Some(100), Some(300)))
        .await
        .expect("push interval-only delta");
    assert!(matches!(outcome, DeltaOutcome::Ack(_)), "{outcome:?}");
    let versions = version_count(&server, BITEMPORAL, "kept").await;

    // The sync listener holds the server state. It stops before the restart
    // so the data directory reopens.
    drop(client);
    drop(listener);
    let _ = shutdown_bus.initiate().await;
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    assert_eq!(ids_valid_at(&server, BITEMPORAL, 250).await, ["kept"]);
    assert!(ids_valid_at(&server, BITEMPORAL, 350).await.is_empty());
    assert_eq!(
        version_count(&server, BITEMPORAL, "kept").await,
        versions,
        "a restart adds no version of the row"
    );
}
