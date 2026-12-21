use super::*;
use crate::wal::WriteGroup;
use crate::wal::manager::{NO_APPLY_KEY, WalManager};

#[test]
fn a_scan_sees_announcements_parts_and_wholeness() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    // Row-write records name their write's source, as the funnel's do.
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let forward = appender.append_put(t, v, d, b"f").expect("forward");
    let group = |group: WriteGroup| WriteGroupRecord {
        schemas: Vec::new(),
        group,
        ops: Vec::new(),
        redo: None,
    };
    appender
        .append_write_group(t, v, d, &group(WriteGroup::announcing(forward.as_u64())))
        .expect("announce");
    let opening = appender
        .append_write_group(t, v, d, &group(WriteGroup::OPENING))
        .expect("open");
    appender
        .append_write_group(t, v, d, &group(WriteGroup::part_of(opening.as_u64(), 1, 1)))
        .expect("part");
    wal.sync().expect("sync");
    let scanned = WalGroups::scan(&wal.replay().expect("replay")).expect("scan");

    let announced = &scanned.groups[&forward.as_u64()];
    assert!(announced.start.is_some() && !announced.is_whole());
    let opened = &scanned.groups[&opening.as_u64()];
    assert!(opened.is_whole());
    assert_eq!(scanned.parts_present(opening.as_u64()), HashSet::from([1]));
    assert!(scanned.present.contains_key(&forward.as_u64()));
}

/// A committed record whole at append and split over the record limit
/// is whole once its last continuation is present, with no part. Before
/// the last one, it is not.
#[test]
fn a_record_whole_at_append_is_whole_without_parts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let record = crate::wal::RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let origin = appender
        .append_whole_transaction_redo(t, v, d, &record)
        .expect("append");
    let continuation = |index: u32| WriteGroupRecord {
        schemas: Vec::new(),
        group: WriteGroup::continuing_closed(origin.as_u64(), index, 2),
        ops: Vec::new(),
        redo: None,
    };
    appender
        .append_write_group(t, v, d, &continuation(1))
        .expect("first continuation");
    wal.sync().expect("sync");
    let cut = WalGroups::scan(&wal.replay().expect("replay")).expect("scan");
    assert!(!cut.groups[&origin.as_u64()].is_whole());

    appender
        .append_write_group(t, v, d, &continuation(2))
        .expect("last continuation");
    wal.sync().expect("sync");
    let scanned = WalGroups::scan(&wal.replay().expect("replay")).expect("scan");
    let group = &scanned.groups[&origin.as_u64()];
    assert!(group.is_whole());
    assert!(group.seen.is_empty(), "no part follows the record");
    assert!(scanned.committed.contains(&origin.as_u64()));
}
