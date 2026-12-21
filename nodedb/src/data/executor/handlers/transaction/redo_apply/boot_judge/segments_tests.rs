use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::WriteGroup;
use crate::wal::manager::{NO_APPLY_KEY, WalManager};

/// A part journalled after a later write applies at its origin: it
/// falls in the origin's cut, and leaves with a refused origin. Each
/// record is handed out once.
#[test]
fn a_part_applies_at_its_origin() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let origin = appender
        .append_put(t, v, d, b"origin")
        .expect("put")
        .as_u64();
    let later = appender
        .append_put(t, v, d, b"later")
        .expect("put")
        .as_u64();
    appender
        .append_write_group(
            t,
            v,
            d,
            &WriteGroupRecord {
                schemas: Vec::new(),
                group: WriteGroup::part_of(origin, 1, 1),
                ops: Vec::new(),
                redo: None,
            },
        )
        .expect("part");
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");

    let mut order = ApplyingOrder::new(&records).expect("order");
    let below_later = order.take_below(&records, later, &BTreeSet::new());
    assert_eq!(below_later.len(), 2, "the origin and its part");
    assert_eq!(
        order.take_below(&records, u64::MAX, &BTreeSet::new()).len(),
        1
    );

    let mut order = ApplyingOrder::new(&records).expect("order");
    let rest = order.take_below(&records, u64::MAX, &BTreeSet::from([origin]));
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].header.lsn, later);
}

/// The marks below a cut are those a write there found: a mark at its
/// own record below it, and a mark appended above it that names a
/// refused frame below it. A later mark waits for a later cut.
#[test]
fn a_cut_raises_the_marks_below_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let appender = wal.appender(NO_APPLY_KEY);
    let mark = |seq| SyncSeqAdvancePayload::new(1, 1, 10, seq);
    let early = appender.append_sync_mark(mark(1)).expect("mark").as_u64();
    let cut = appender.append_sync_mark(mark(5)).expect("mark").as_u64();
    appender
        .append_sync_mark(mark(2).at_frame(early))
        .expect("late mark");
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");

    let mut order = ApplyingOrder::new(&records).expect("order");
    let below = order.marks_below(cut);
    assert_eq!(below.sync_hwm.get(&(1, 10)).copied(), Some(2));
    let rest = order.marks_below(u64::MAX);
    assert_eq!(rest.sync_hwm.get(&(1, 10)).copied(), Some(5));
}

/// The start of a committed record, its boundary and its announcement,
/// writes nothing, so the verdicts on either side of it share one
/// commit. A row write does write.
#[test]
fn a_record_start_writes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    appender
        .append_write_group(
            t,
            v,
            d,
            &WriteGroupRecord {
                schemas: Vec::new(),
                group: WriteGroup::announcing(7),
                ops: Vec::new(),
                redo: None,
            },
        )
        .expect("announce");
    wal.sync().expect("sync");
    let start = wal.replay().expect("replay");
    assert!(writes_nothing(&start).expect("inert"));
    appender.append_put(t, v, d, b"row").expect("put");
    wal.sync().expect("sync");
    assert!(!writes_nothing(&wal.replay().expect("replay")).expect("inert"));
}
