use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;

#[test]
fn next_lsn_continues_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal_dir");

    {
        let wal = WalManager::open_for_testing(&path).unwrap();
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(1),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                b"a",
            )
            .unwrap();
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(1),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                b"b",
            )
            .unwrap();
        wal.sync().unwrap();
    }

    // The sync's time anchor took LSN 3.
    let wal = WalManager::open_for_testing(&path).unwrap();
    assert_eq!(wal.next_lsn(), Lsn::new(4));

    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"c",
        )
        .unwrap();
    assert_eq!(lsn, Lsn::new(4));
}

#[test]
fn truncate_reclaims_space() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal_dir");

    let wal = WalManager::open_for_testing(&path).unwrap();

    let t = TenantId::new(1);
    let v = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    for i in 0..10u32 {
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, format!("val-{i}").as_bytes())
            .unwrap();
    }
    wal.sync().unwrap();

    let result = wal.truncate_before(Lsn::new(5)).unwrap();
    assert_eq!(result.segments_deleted, 0);

    let records = wal.replay().unwrap();
    assert_eq!(records.len(), 10);
}

#[test]
fn total_size_and_list_segments() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal_dir");

    let wal = WalManager::open_for_testing(&path).unwrap();
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"data",
        )
        .unwrap();
    wal.sync().unwrap();

    let size = wal.total_size_bytes().unwrap();
    assert!(size > 0);

    let segments = wal.list_segments().unwrap();
    assert_eq!(segments.len(), 1);
}

#[cfg(feature = "failpoints")]
#[test]
fn sync_out_of_space_flips_wal_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalManager::open_for_testing(&dir.path().join("wal_dir")).unwrap();
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"data",
        )
        .unwrap();

    let _fail = crate::fail_point::FailGuard::fail("wal::flush_out_of_space", "device full");
    let err = wal.sync().expect_err("sync must surface OutOfSpace");
    assert!(matches!(
        err,
        crate::Error::Wal(nodedb_wal::WalError::OutOfSpace { .. })
    ));
    assert!(wal.is_read_only());
}

#[test]
fn wal_floor_stats_tracks_holds_and_retained_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let wal = WalManager::open_for_testing(&dir.path().join("wal_dir")).unwrap();
    let t = TenantId::new(1);
    let v = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    for i in 0..4u32 {
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, format!("val-{i}").as_bytes())
            .unwrap();
    }
    wal.sync().unwrap();

    assert_eq!(wal.wal_floor_stats(), WalFloorStats::default());

    let hold = wal.floor_holds().hold(Lsn::new(1));
    let stats = wal.wal_floor_stats();
    assert_eq!(stats.hold_count, 1);
    assert_eq!(stats.lowest_lsn, 1);
    assert_eq!(stats.lag_lsns, wal.next_lsn().as_u64() - 1);
    assert_eq!(stats.retained_bytes, wal.total_size_bytes().unwrap());
    assert!(stats.retained_bytes > 0);

    drop(hold);
    assert_eq!(wal.wal_floor_stats(), WalFloorStats::default());
}
