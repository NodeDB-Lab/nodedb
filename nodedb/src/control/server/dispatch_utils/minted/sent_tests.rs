use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::OutcomeFloor;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::WalManager;
use crate::wal::manager::NO_APPLY_KEY;

fn sent_record(wal: &Arc<WalManager>, floor: &Arc<OutcomeFloor>) -> (SentRecords, Lsn) {
    let minted = MintedRecords::open(floor);
    let lsn = minted
        .appender(wal, NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"x",
        )
        .expect("append");
    (SentRecords::sent(minted), lsn)
}

/// The task that owns sent records is aborted mid-wait. The window
/// holds: nothing leaks, and the floor stays below the record.
#[tokio::test]
async fn an_aborted_owner_holds_its_sent_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let (sent, lsn) = sent_record(&wal, &floor);

    let owner = tokio::spawn(async move {
        std::future::pending::<()>().await;
        sent.settle();
    });
    tokio::task::yield_now().await;
    owner.abort();
    assert!(owner.await.is_err(), "the owner was aborted");

    assert!(floor.floor() < lsn, "restart replay must reach the record");
    assert_eq!(floor.leaked_windows(), 0);
    assert_eq!(floor.held_windows(), 1);
}

#[test]
fn settled_sent_records_release_the_floor_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let (sent, lsn) = sent_record(&wal, &floor);

    sent.settle();

    assert!(floor.floor() >= lsn);
    assert_eq!(floor.leaked_windows(), 0);
    assert_eq!(floor.held_windows(), 0);
}
