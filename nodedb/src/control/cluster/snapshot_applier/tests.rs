// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;
use std::time::Duration;

use nodedb_cluster::METADATA_GROUP_ID;

use super::applier::DataPlaneSnapshotApplier;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::snapshot_install::SnapshotInstallError;
use crate::control::state::SharedState;
use crate::types::TenantDataSnapshot;
use crate::wal::WalManager;

/// A data-group snapshot that holds a new incarnation's rows reaches this
/// node before the metadata entry that created the incarnation. No core
/// receives the rows until the metadata group applied the snapshot's
/// floor, so the incarnation's storage clear, which runs inside that
/// apply, precedes them.
#[tokio::test(flavor = "multi_thread")]
async fn new_incarnation_rows_wait_for_the_metadata_floor() {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("floor.wal")).expect("test WAL"),
    );
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    let watcher = shared.applied_index_watcher(METADATA_GROUP_ID);
    let floor = watcher.current() + 3;
    let snapshot = TenantDataSnapshot {
        documents_versioned: vec![(
            "1:1:1/recreated:doc1\x0000000000000000000001".to_string(),
            b"new".to_vec(),
        )],
        metadata_floor: floor,
        group_calvin: Some(crate::types::GroupCalvinCut::default()),
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&snapshot).expect("encode snapshot");
    let applier = Arc::new(DataPlaneSnapshotApplier::new(Arc::clone(&shared)));

    let refused = applier
        .install_within(7, &bytes, Duration::from_millis(100))
        .await;
    assert!(matches!(
        refused,
        Err(SnapshotInstallError::MetadataBehind { floor: f, .. }) if f == floor
    ));
    assert!(
        sides[0].request_rx.try_pop().is_err(),
        "no core receives the rows while the metadata group lags the floor"
    );

    let installing = {
        let applier = Arc::clone(&applier);
        let bytes = bytes.clone();
        tokio::spawn(async move {
            applier
                .install_within(7, &bytes, Duration::from_secs(30))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(sides[0].request_rx.try_pop().is_err());

    watcher.bump(floor);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let delivered = loop {
        if sides[0].request_rx.try_pop().is_ok() {
            break true;
        }
        if std::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    installing.abort();
    assert!(delivered, "the rows reach the core once the floor applied");
}
