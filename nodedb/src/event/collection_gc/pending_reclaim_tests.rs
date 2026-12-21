use nodedb_types::Hlc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::{StoredCollection, StoredPendingReclaim};
use crate::types::DatabaseId;
use crate::wal::WalManager;

/// A reclaim queued against incarnation 1 finds incarnation 2 under the
/// name. It drops the retry and sends nothing to the Data Plane, whose
/// storage for the name now belongs to incarnation 2.
#[tokio::test(flavor = "multi_thread")]
async fn a_reclaim_for_incarnation_one_never_touches_incarnation_two() {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("reclaim.wal")).expect("test WAL"),
    );
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let mut side = sides.pop().expect("one data side");
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let catalog = state.credentials.catalog();

    let mut second = StoredCollection::stamped_for_test(1, "events", "tester");
    second.modification_hlc = Hlc::new(20, 0);
    catalog
        .put_collection(DatabaseId::DEFAULT, &second)
        .expect("seed incarnation 2");
    let entry = StoredPendingReclaim {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: "events".to_string(),
        purge_lsn: 500,
        enqueued_at_ns: 0,
        last_error: String::new(),
        attempts: 0,
        target_hlc: Some(Hlc::new(10, 0)),
        cancelled_create: false,
    };
    catalog.enqueue_pending_reclaim(&entry).expect("queue");

    drain_once(&state)
        .await
        .expect("drain drops the stale retry");

    assert!(
        catalog.load_pending_reclaim_queue().unwrap().is_empty(),
        "the stale retry is dropped"
    );
    let live = catalog
        .get_committed_collection(DatabaseId::DEFAULT, 1, "events")
        .unwrap()
        .expect("incarnation 2 keeps its row");
    assert_eq!(live.modification_hlc, Hlc::new(20, 0));
    assert!(
        side.request_rx.try_pop().is_err(),
        "no reclaim reaches the Data Plane"
    );
    assert!(
        !state
            .quiesce
            .is_draining(DatabaseId::DEFAULT.as_u64(), 1, "events"),
        "the retry releases its drain hold"
    );
}

fn queued(name: &str, target_hlc: Option<Hlc>) -> StoredPendingReclaim {
    StoredPendingReclaim {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: name.to_string(),
        purge_lsn: 500,
        enqueued_at_ns: 0,
        last_error: String::new(),
        attempts: 0,
        target_hlc,
        cancelled_create: false,
    }
}

/// A scan that never closes bounds its row's retry, and the pass still
/// reaches the next row.
#[tokio::test(start_paused = true)]
async fn a_hung_scan_never_stalls_other_rows() {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("hung.wal")).expect("test WAL"),
    );
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let mut side = sides.pop().expect("one data side");
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let catalog = state.credentials.catalog();

    // "hung" has an open scan that never closes.
    let _scan = state
        .quiesce
        .try_start_scan(DatabaseId::DEFAULT.as_u64(), 1, "hung")
        .expect("scan opens");
    catalog
        .enqueue_pending_reclaim(&queued("hung", None))
        .expect("queue hung");
    // "stale" is owned by a later incarnation, so its retry is dropped.
    let mut later = StoredCollection::stamped_for_test(1, "stale", "tester");
    later.modification_hlc = Hlc::new(20, 0);
    catalog
        .put_collection(DatabaseId::DEFAULT, &later)
        .expect("seed the later incarnation");
    catalog
        .enqueue_pending_reclaim(&queued("stale", Some(Hlc::new(10, 0))))
        .expect("queue stale");

    drain_once(&state)
        .await
        .expect("a row with open scans waits for the next pass without failing it");

    let rows = catalog.load_pending_reclaim_queue().unwrap();
    assert_eq!(rows.len(), 1, "only the hung row stays: {rows:?}");
    assert_eq!(rows[0].name, "hung");
    assert_eq!(rows[0].attempts, 1);
    assert!(
        side.request_rx.try_pop().is_err(),
        "no purge reached the Data Plane while the scan stayed open"
    );
}

/// At boot, a row whose scans stay open keeps its row with the attempt
/// recorded, and the boot pass still succeeds.
#[tokio::test(start_paused = true)]
async fn an_open_scan_at_boot_does_not_fail_the_boot() {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("boot.wal")).expect("test WAL"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let catalog = state.credentials.catalog();
    let _leaked = state
        .quiesce
        .try_start_scan(DatabaseId::DEFAULT.as_u64(), 1, "leaked")
        .expect("scan opens");
    catalog
        .enqueue_pending_reclaim(&queued("leaked", None))
        .expect("queue leaked");

    drain_at_boot(&state)
        .await
        .expect("an open scan at boot does not fail the boot");

    let rows = catalog.load_pending_reclaim_queue().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].attempts, 1);
}
