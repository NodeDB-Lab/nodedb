// SPDX-License-Identifier: BUSL-1.1

//! Valid time a sync delta names in its envelope.
//!
//! A CRDT row body never carries `_ts_valid_from` or `_ts_valid_until`.
//! The delta push names the interval beside the delta instead. Origin
//! checks it with the INSERT rule and stamps the row version it writes.
//! `AS OF VALID TIME t` then reads the version whose interval holds `t`.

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

/// Push `row` with the envelope interval `valid_time` and return the outcome.
async fn push(
    client: &mut SyncTestClient,
    collection: &str,
    row: &str,
    ids: (u64, u64),
    valid_time: (Option<i64>, Option<i64>),
) -> DeltaOutcome {
    let delta = PeerDoc::new(ids.0).write(collection, row, &[email(&format!("{row}@x.io"))]);
    client
        .push_delta_with_valid_time(collection, row, ids, delta, valid_time)
        .await
        .expect("push delta")
}

/// A delta valid over `[100, 200)` lands with that interval. A delta that
/// names none lands valid for all time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_envelope_interval_stamps_the_row_version() {
    let (server, mut client) = sync_fixture().await;
    let named = push(
        &mut client,
        BITEMPORAL,
        "named",
        (71, 1),
        (Some(100), Some(200)),
    )
    .await;
    assert!(matches!(named, DeltaOutcome::Ack(_)), "{named:?}");
    let plain = push(&mut client, BITEMPORAL, "plain", (72, 2), (None, None)).await;
    assert!(matches!(plain, DeltaOutcome::Ack(_)), "{plain:?}");

    assert_eq!(
        ids_valid_at(&server, BITEMPORAL, 150).await,
        ["named", "plain"]
    );
    assert_eq!(ids_valid_at(&server, BITEMPORAL, 250).await, ["plain"]);
    assert_eq!(ids_valid_at(&server, BITEMPORAL, 0).await, ["plain"]);
}

/// A later delta for the same row that names no interval keeps the stored
/// one, as an UPDATE does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delta_without_an_interval_keeps_the_stored_one() {
    let (server, mut client) = sync_fixture().await;
    let mut peer = PeerDoc::new(75);
    let first = peer.write(BITEMPORAL, "kept", &[email("v1@x.io")]);
    let outcome = client
        .push_delta_with_valid_time(BITEMPORAL, "kept", (75, 1), first, (Some(100), Some(200)))
        .await
        .expect("push first delta");
    assert!(matches!(outcome, DeltaOutcome::Ack(_)), "{outcome:?}");
    let second = peer.write(BITEMPORAL, "kept", &[email("v2@x.io")]);
    let outcome = client
        .push_delta_with_valid_time(BITEMPORAL, "kept", (75, 2), second, (None, None))
        .await
        .expect("push second delta");
    assert!(matches!(outcome, DeltaOutcome::Ack(_)), "{outcome:?}");

    let current = server
        .query_text(&format!(
            "SELECT email FROM {BITEMPORAL} AS OF VALID TIME 150 WHERE id = 'kept'"
        ))
        .await
        .expect("valid-time read");
    assert_eq!(current, ["v2@x.io"]);
    assert!(ids_valid_at(&server, BITEMPORAL, 250).await.is_empty());
}

/// An empty interval, an end without a start, and an interval sent to a
/// collection without valid time are refused with a typed reject. No row
/// lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invalid_envelope_interval_is_a_typed_reject() {
    let (server, mut client) = sync_fixture().await;
    let cases = [
        (
            BITEMPORAL,
            "empty",
            (81, 1),
            (Some(200), Some(200)),
            "_ts_valid_until",
        ),
        (
            BITEMPORAL,
            "until",
            (82, 2),
            (None, Some(200)),
            "_ts_valid_until",
        ),
        (
            PLAIN,
            "plain",
            (83, 3),
            (Some(100), Some(200)),
            "_ts_valid_from",
        ),
    ];
    for (collection, row, ids, valid_time, bound) in cases {
        match push(&mut client, collection, row, ids, valid_time).await {
            DeltaOutcome::Reject(reject) => match reject.compensation {
                Some(CompensationHint::SchemaViolation { field, .. }) => {
                    assert_eq!(field, bound, "{row}")
                }
                other => panic!("{row}: expected a schema violation, got {other:?}"),
            },
            DeltaOutcome::Ack(ack) => panic!("{row}: an invalid interval applied: {ack:?}"),
        }
        let ids = server
            .query_text(&format!("SELECT id FROM {collection} WHERE id = '{row}'"))
            .await
            .unwrap_or_else(|e| panic!("{row}: read: {e}"));
        assert!(ids.is_empty(), "{row}: a refused delta wrote its row");
    }
}

/// The interval rides the WAL record, so a restart replays the version with
/// the interval the live apply stamped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_envelope_interval_survives_a_restart() {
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
    let outcome = push(
        &mut client,
        BITEMPORAL,
        "kept",
        (91, 1),
        (Some(100), Some(200)),
    )
    .await;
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

    assert_eq!(ids_valid_at(&server, BITEMPORAL, 150).await, ["kept"]);
    assert!(ids_valid_at(&server, BITEMPORAL, 250).await.is_empty());
    assert_eq!(
        version_count(&server, BITEMPORAL, "kept").await,
        versions,
        "a restart adds no version of the row"
    );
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
