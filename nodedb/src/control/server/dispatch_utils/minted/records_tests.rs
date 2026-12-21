use super::*;
use crate::wal::manager::NO_APPLY_KEY;

fn owner() -> RecordOwner {
    RecordOwner {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
    }
}

fn append(wal: &Arc<WalManager>, minted: &MintedRecords, body: &[u8]) -> Lsn {
    minted
        .appender(wal, NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            body,
        )
        .expect("append")
}

fn open_wal(dir: &tempfile::TempDir) -> Arc<WalManager> {
    Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"))
}

fn replayed(wal: &WalManager) -> Vec<u64> {
    wal.sync().expect("sync");
    wal.replay()
        .expect("replay")
        .iter()
        .map(|record| record.header.lsn)
        .collect()
}

#[test]
fn settled_records_release_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let lsn = append(&wal, &minted, b"a");
    assert!(floor.floor() < lsn);
    minted.settle();
    assert_eq!(floor.floor(), lsn);
}

#[test]
fn held_records_keep_the_floor_below_them() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let lsn = append(&wal, &minted, b"a");
    minted.hold();
    assert!(floor.floor() < lsn);
    assert_eq!(floor.leaked_windows(), 0, "a hold is not a leak");
}

#[tokio::test]
async fn a_resent_record_is_never_cancelled() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"a",
        )
        .expect("append");
    let resent = MintedRecords::resend(&floor, lsn).expect("the floor is below the record");
    assert!(floor.floor() < lsn);
    resent.cancel(&wal, owner(), 0).await.expect("cancel");
    wal.sync().expect("sync");
    let replayed: Vec<u64> = wal
        .replay()
        .expect("replay")
        .iter()
        .map(|record| record.header.lsn)
        .collect();
    assert!(replayed.contains(&lsn.as_u64()), "no marker names it");
    assert_eq!(floor.floor(), lsn);
    assert!(
        MintedRecords::resend(&floor, lsn).is_err(),
        "the floor passed the record"
    );
}

#[tokio::test]
async fn cancelled_records_are_dropped_from_replay_and_release_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let first = append(&wal, &minted, b"a");
    let second = append(&wal, &minted, b"b");
    assert_eq!(minted.lsns(), vec![first, second]);
    minted.cancel(&wal, owner(), 0).await.expect("cancel");
    assert!(
        wal.durable_through() > second.as_u64(),
        "markers are durable"
    );
    let replayed: Vec<u64> = wal
        .replay()
        .expect("replay")
        .iter()
        .map(|record| record.header.lsn)
        .collect();
    assert!(!replayed.contains(&first.as_u64()));
    assert!(!replayed.contains(&second.as_u64()));
    assert!(floor.floor() >= second, "the window settled");
}

#[test]
fn records_dropped_before_dispatch_are_cancelled_and_release_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let first = append(&wal, &minted, b"a");
    let second = append(&wal, &minted, b"b");
    drop(minted);
    let replayed = replayed(&wal);
    assert!(!replayed.contains(&first.as_u64()));
    assert!(!replayed.contains(&second.as_u64()));
    assert!(floor.floor() >= second, "the window settled");
    assert_eq!(floor.leaked_windows(), 0);
    assert_eq!(floor.held_windows(), 0);
}

#[test]
fn records_dropped_after_dispatch_keep_the_floor_below_them() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let lsn = append(&wal, &minted, b"a");
    minted.mark_sent();
    drop(minted);
    assert!(replayed(&wal).contains(&lsn.as_u64()), "no marker names it");
    assert!(floor.floor() < lsn);
    assert_eq!(
        floor.leaked_windows(),
        1,
        "the dropped window files its leak"
    );
}

#[test]
fn a_dropped_set_with_nothing_appended_settles() {
    let floor = OutcomeFloor::new();
    drop(MintedRecords::open(&floor));
    assert_eq!(floor.leaked_windows(), 0);
    assert_eq!(floor.held_windows(), 0);
}

#[test]
fn a_dropped_resend_settles_without_a_marker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"a",
        )
        .expect("append");
    drop(MintedRecords::resend(&floor, lsn).expect("the floor is below the record"));
    assert!(replayed(&wal).contains(&lsn.as_u64()), "no marker names it");
    assert_eq!(floor.floor(), lsn);
    assert_eq!(floor.leaked_windows(), 0);
}

#[cfg(feature = "failpoints")]
#[test]
fn a_failed_drop_cancel_holds_the_window() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let lsn = append(&wal, &minted, b"a");
    {
        let _fail = crate::fail_point::FailGuard::fail("wal::append_write_aborted", "disk full");
        drop(minted);
    }
    assert!(replayed(&wal).contains(&lsn.as_u64()), "no marker names it");
    assert!(floor.floor() < lsn);
    assert_eq!(floor.held_windows(), 1);
    assert_eq!(floor.leaked_windows(), 0);
}

/// A writer that appended a record and has not sent it yet owns it, so a
/// resend cannot race it to a core.
#[test]
fn a_resend_is_refused_while_a_live_window_owns_the_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let minted = MintedRecords::open(&floor);
    let lsn = append(&wal, &minted, b"a");

    assert!(floor.floor() < lsn);
    assert!(
        MintedRecords::resend(&floor, lsn).is_err(),
        "the writer owns it"
    );

    minted.settle();
}

/// A record whose owner closed has a final outcome, even while an older
/// window keeps the floor below it.
#[test]
fn a_resend_is_refused_after_the_owner_closed_above_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let floor = OutcomeFloor::new();
    let older = MintedRecords::open(&floor);
    append(&wal, &older, b"a");
    let newer = MintedRecords::open(&floor);
    let lsn = append(&wal, &newer, b"b");
    newer.settle();

    assert!(floor.floor() < lsn, "the older window holds the floor");
    assert!(
        MintedRecords::resend(&floor, lsn).is_err(),
        "its outcome is final"
    );

    older.settle();
    assert!(floor.floor() >= lsn);
}
