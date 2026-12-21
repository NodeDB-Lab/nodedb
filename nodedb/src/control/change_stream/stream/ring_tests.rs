use super::*;
use crate::control::change_stream::ChangeOperation;
use crate::types::Lsn;

const GROUP: ChangePartition = ChangePartition(4);

fn change(index: u64, ordinal: u64) -> PositionedChange {
    PositionedChange {
        position: CdcOffset::data_event(0, index, ordinal),
        database_id: DatabaseId::DEFAULT,
        event: ChangeEvent {
            lsn: Lsn::new(index),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: nodedb_types::RowIdentity::from_user_key(format!("{index}.{ordinal}")),
            operation: ChangeOperation::Insert,
            timestamp_ms: index,
            after: None,
        },
    }
}

fn run(after: u64, through: u64, changes: Vec<PositionedChange>) -> ChangeRun {
    ChangeRun {
        partition: GROUP,
        after: Some(CdcOffset::whole_index(after)),
        through: CdcOffset::whole_index(through),
        changes,
    }
}

fn scope() -> ReplayScope<'static> {
    ReplayScope {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        collection: None,
    }
}

fn at(cursor: &ChangeCursor) -> ReplayStart {
    ReplayStart::Cursor(cursor.clone())
}

#[test]
fn a_repeated_run_appends_nothing() {
    let mut ring = ReplayRing::new(16);
    let first = ring.append(run(9, 11, vec![change(10, 1), change(11, 1)]));
    assert_eq!(first.events.len(), 2);
    // The same stretch from another replica after a leader change.
    let again = ring.append(run(
        9,
        12,
        vec![change(10, 1), change(11, 1), change(12, 1)],
    ));
    assert_eq!(again.events.len(), 1);
    assert_eq!(again.after, CdcOffset::whole_index(11));
    assert_eq!(again.events[0].position(), CdcOffset::data_event(0, 12, 1));
}

#[test]
fn a_cursor_from_another_node_resumes_at_the_same_event() {
    let mut leader = ReplayRing::new(16);
    let mut follower = ReplayRing::new(16);
    for ring in [&mut leader, &mut follower] {
        ring.append(run(0, 3, vec![change(1, 1), change(2, 1), change(3, 1)]));
    }
    let page = leader
        .replay(scope(), &ReplayStart::Timestamp(0), 2)
        .expect("replay");
    assert!(page.has_more);
    let resumed = follower
        .replay(scope(), &at(&page.cursor), 16)
        .expect("the follower holds the same feed");
    assert_eq!(resumed.events.len(), 1);
    assert_eq!(resumed.events[0].position(), CdcOffset::data_event(0, 3, 1));
}

#[test]
fn a_hole_expires_every_cursor_below_it() {
    let mut ring = ReplayRing::new(16);
    ring.append(run(0, 2, vec![change(1, 1), change(2, 1)]));
    let page = ring
        .replay(scope(), &ReplayStart::Timestamp(0), 16)
        .expect("replay");
    // Entries 3..=5 never reached this node.
    let appended = ring.append(run(5, 6, vec![change(6, 1)]));
    assert_eq!(appended.events[0].floor(), CdcOffset::whole_index(5));
    assert_eq!(
        ring.replay(scope(), &at(&page.cursor), 16).err(),
        Some(ReplayError::Expired)
    );
    let mut past = ChangeCursor::default();
    past.raise(GROUP, CdcOffset::whole_index(5));
    assert_eq!(
        ring.replay(scope(), &at(&past), 16)
            .expect("replay")
            .events
            .len(),
        1
    );
}

#[test]
fn an_install_floor_and_eviction_expire_older_cursors() {
    let mut ring = ReplayRing::new(2);
    ring.append(run(0, 3, vec![change(1, 1), change(2, 1), change(3, 1)]));
    let mut cursor = ChangeCursor::default();
    cursor.raise(GROUP, CdcOffset::whole_index(0));
    assert_eq!(
        ring.replay(scope(), &at(&cursor), 16).err(),
        Some(ReplayError::Expired),
        "event 1 was evicted before this cursor consumed it"
    );
    cursor.raise(GROUP, CdcOffset::data_event(0, 1, 1));
    assert!(ring.replay(scope(), &at(&cursor), 16).is_ok());
    ring.raise_floor(GROUP, CdcOffset::whole_index(8));
    assert_eq!(
        ring.replay(scope(), &at(&cursor), 16).err(),
        Some(ReplayError::Expired)
    );
}

#[test]
fn a_timestamp_replay_resumes_past_the_events_it_skipped() {
    let mut ring = ReplayRing::new(16);
    ring.append(run(0, 3, vec![change(1, 1), change(2, 1), change(3, 1)]));
    let page = ring
        .replay(scope(), &ReplayStart::Timestamp(3), 16)
        .expect("replay");
    assert_eq!(page.events.len(), 1);
    assert_eq!(
        page.cursor.position(GROUP),
        Some(CdcOffset::data_event(0, 3, 1))
    );
    assert!(
        ring.replay(scope(), &at(&page.cursor), 16)
            .expect("replay")
            .events
            .is_empty()
    );
}
