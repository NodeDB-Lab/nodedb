use super::*;
use crate::control::change_stream::{ChangeEvent, ChangeOperation, SequencedChangeEvent};
use crate::types::{DatabaseId, Lsn, TenantId};

const GROUP: ChangePartition = ChangePartition(2);

fn event_at(index: u64, ordinal: u64) -> SequencedChangeEvent {
    SequencedChangeEvent::new(
        GROUP,
        CdcOffset::data_event(0, index, ordinal),
        CdcOffset::ZERO,
        DatabaseId::DEFAULT,
        ChangeEvent {
            lsn: Lsn::new(index),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: nodedb_types::RowIdentity::from_user_key(format!("row-{index}.{ordinal}")),
            operation: ChangeOperation::Update,
            timestamp_ms: index * 10,
            after: None,
        },
    )
}

fn event(index: u64) -> SequencedChangeEvent {
    event_at(index, 1)
}

fn persist(journal: &ChangeJournal, after: u64, through: u64, events: &[SequencedChangeEvent]) {
    journal
        .persist(
            GROUP,
            CdcOffset::whole_index(after),
            CdcOffset::whole_index(through),
            events.iter().map(JournalRow::of_sequenced),
        )
        .expect("persist");
}

#[test]
fn a_journaled_feed_loads_back_in_position_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = ChangeJournal::open(dir.path(), 8).expect("open");
    persist(&journal, 0, 2, &[event(1), event(2)]);
    persist(&journal, 0, 5, &[event(4)]);
    drop(journal);

    let journal = ChangeJournal::open(dir.path(), 8).expect("reopen");
    let feeds = journal.load(8).expect("load");
    assert_eq!(feeds.len(), 1);
    let feed = &feeds[0];
    assert_eq!(feed.after, CdcOffset::whole_index(0));
    assert_eq!(feed.through, CdcOffset::whole_index(5));
    assert_eq!(feed.skipped, None);
    let positions: Vec<CdcOffset> = feed.changes.iter().map(|c| c.position).collect();
    assert_eq!(
        positions,
        vec![
            CdcOffset::data_event(0, 1, 1),
            CdcOffset::data_event(0, 2, 1),
            CdcOffset::data_event(0, 4, 1),
        ]
    );
    assert_eq!(feed.changes[1].event.document_id.as_str(), "row-2.1");
    assert_eq!(feed.changes[1].event.operation, ChangeOperation::Update);
    assert_eq!(feed.changes[1].event.timestamp_ms, 20);

    // A tail of two leaves the oldest row to a catch-up read.
    let feed = &journal.load(2).expect("load")[0];
    assert_eq!(feed.changes.len(), 2);
    assert_eq!(feed.skipped, Some(CdcOffset::data_event(0, 1, 1)));
}

#[test]
fn retention_and_holes_raise_the_journal_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = ChangeJournal::open(dir.path(), 2).expect("open");
    persist(&journal, 0, 3, &[event(1), event(2), event(3)]);
    let feed = &journal.load(8).expect("load")[0];
    assert_eq!(feed.changes.len(), 2, "retention keeps two rows");
    assert_eq!(feed.after, CdcOffset::data_event(0, 1, 1));

    persist(&journal, 9, 10, &[event(10)]);
    let feed = &journal.load(8).expect("load")[0];
    assert_eq!(feed.after, CdcOffset::whole_index(9));
    assert_eq!(feed.changes.len(), 1);
}

/// Retention keeps the newest entry whole when it alone passes the
/// bound, so a consumer at its start reads every event of it.
#[test]
fn retention_keeps_the_entry_of_the_first_kept_row_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = ChangeJournal::open(dir.path(), 2).expect("open");
    let large: Vec<SequencedChangeEvent> = (1..=5).map(|ordinal| event_at(3, ordinal)).collect();
    persist(&journal, 0, 2, &[event(1), event(2)]);
    persist(&journal, 0, 3, &large);
    let feed = &journal.load(16).expect("load")[0];
    assert_eq!(feed.changes.len(), 5, "entry 3 stays whole");
    assert_eq!(feed.after, CdcOffset::data_event(0, 2, 1));
}

/// A staged page sits above `through` uncounted. The persist whose
/// `through` covers it counts it, and a load drops one it never covered.
#[test]
fn staged_rows_count_once_their_floor_covers_them() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = ChangeJournal::open(dir.path(), 64).expect("open");
    persist(&journal, 0, 1, &[event(1)]);
    let page = [event_at(2, 1), event_at(2, 2)];
    let staged = [event_at(3, 1)];
    journal
        .spill(GROUP, page.iter().map(JournalRow::of_sequenced))
        .expect("spill");
    journal
        .spill(GROUP, staged.iter().map(JournalRow::of_sequenced))
        .expect("spill");
    let read = journal
        .read(
            GROUP,
            CdcOffset::whole_index(1),
            CdcOffset::whole_index(2),
            None,
            16,
        )
        .expect("read");
    assert_eq!(read.changes.len(), 2, "a catch-up read serves the page");
    assert_eq!(read.scanned_through, CdcOffset::whole_index(2));

    persist(&journal, 0, 2, &[]);
    let feed = &journal.load(16).expect("load")[0];
    assert_eq!(
        feed.changes.len(),
        3,
        "entry 3 never settled: boot drops it"
    );
    let read = journal
        .read(
            GROUP,
            CdcOffset::whole_index(2),
            CdcOffset::whole_index(3),
            None,
            16,
        )
        .expect("read");
    assert!(read.changes.is_empty());
}

#[test]
fn load_drops_rows_for_partition_without_feed_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = ChangeJournal::open(dir.path(), 64).expect("open");
    let orphan = ChangePartition(99);
    let staged = [event_at(1, 1)];
    journal
        .spill(orphan, staged.iter().map(JournalRow::of_sequenced))
        .expect("spill orphan");
    assert!(journal.load(16).expect("load").is_empty());
    let read = journal
        .read(orphan, CdcOffset::ZERO, CdcOffset::whole_index(1), None, 16)
        .expect("read orphan");
    assert!(read.changes.is_empty());
}

#[test]
fn read_with_zero_limit_returns_no_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let journal = ChangeJournal::open(dir.path(), 64).expect("open");
    persist(&journal, 0, 2, &[event(1), event(2)]);
    let read = journal
        .read(GROUP, CdcOffset::ZERO, CdcOffset::whole_index(2), None, 0)
        .expect("read limit 0");
    assert!(read.changes.is_empty());
    assert_eq!(read.scanned_through, CdcOffset::ZERO);
}
