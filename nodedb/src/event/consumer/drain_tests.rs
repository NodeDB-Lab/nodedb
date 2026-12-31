use std::sync::Arc;

use super::*;
use crate::event::bus::create_event_bus_with_capacity;
use crate::event::types::{EventSource, RowId, WriteOp};
use crate::types::{DatabaseId, TenantId, VShardId};

fn make_event(seq: u64) -> WriteEvent {
    WriteEvent {
        sequence: seq,
        collection: Arc::from("test"),
        op: WriteOp::Insert,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("row-1")),
        lsn: Lsn::new(seq * 10),
        record: None,
        database_id: DatabaseId::new(7),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(b"data".as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn contiguous_events_are_taken_without_a_drop() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 16);
    for seq in 1..=3 {
        producers[0].emit(make_event(seq));
    }
    let metrics = CoreMetrics::new();
    let mut cursor = RingCursor::new();
    let drained = cursor.drain(&mut consumers[0], &metrics, 0, 3);
    assert_eq!(drained.events.len(), 3);
    assert!(!drained.dropped);
}

/// Every event taken off the ring is returned, including the one after a
/// gap: each is a real event, and the guard decides whether to deliver
/// it.
#[test]
fn a_gap_is_reported_and_every_event_is_returned() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 16);
    producers[0].emit(make_event(1));
    producers[0].emit(make_event(2));
    producers[0].emit(make_event(4));
    let metrics = CoreMetrics::new();
    let mut cursor = RingCursor::new();
    let drained = cursor.drain(&mut consumers[0], &metrics, 0, 4);
    let sequences: Vec<u64> = drained.events.iter().map(|e| e.sequence).collect();
    assert_eq!(sequences, vec![1, 2, 4]);
    assert!(drained.dropped);
}

/// A ring that ran empty below the emitted counter dropped its newest
/// events, even though no later event shows a gap.
#[test]
fn a_tail_drop_is_reported() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 4);
    for seq in 1..=4 {
        assert!(producers[0].emit(make_event(seq)));
    }
    assert!(!producers[0].emit(make_event(5)));
    let emitted = consumers[0].progress().emitted();
    let metrics = CoreMetrics::new();
    let mut cursor = RingCursor::new();
    let drained = cursor.drain(&mut consumers[0], &metrics, 0, emitted);
    assert_eq!(drained.events.len(), 4);
    assert!(drained.dropped);
}

/// After a tail drop the cursor stops reporting it: the dropped numbers
/// are recovery's, so the next empty drain reports nothing and a new
/// snapshot settles.
#[test]
fn a_tail_drop_is_reported_once_and_later_snapshots_settle() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 4);
    for seq in 1..=4 {
        assert!(producers[0].emit(make_event(seq)));
    }
    assert!(!producers[0].emit(make_event(5)));
    let emitted = consumers[0].progress().emitted();
    let metrics = CoreMetrics::new();
    let mut cursor = RingCursor::new();
    assert!(
        cursor
            .drain(&mut consumers[0], &metrics, 0, emitted)
            .dropped
    );

    cursor.take_snapshot(Lsn::new(50), emitted);
    let drained = cursor.drain(&mut consumers[0], &metrics, 0, emitted);
    assert!(!drained.dropped, "a tail drop is reported once");
    assert_eq!(cursor.settled_bound(), Some(Lsn::new(50)));

    producers[0].emit(make_event(emitted + 1));
    let drained = cursor.drain(&mut consumers[0], &metrics, 0, emitted + 1);
    assert!(
        !drained.dropped,
        "the next event after a tail drop is not a gap"
    );
}

#[test]
fn the_snapshot_settles_once_its_events_are_taken() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 16);
    let metrics = CoreMetrics::new();
    let mut cursor = RingCursor::new();
    producers[0].emit(make_event(1));
    cursor.take_snapshot(Lsn::new(50), 2);
    cursor.drain(&mut consumers[0], &metrics, 0, 1);
    assert_eq!(cursor.settled_bound(), None);
    producers[0].emit(make_event(2));
    cursor.drain(&mut consumers[0], &metrics, 0, 2);
    assert_eq!(cursor.settled_bound(), Some(Lsn::new(50)));
    assert_eq!(cursor.settled_bound(), None);
}

#[test]
fn a_drop_discards_the_waiting_snapshot() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 16);
    let metrics = CoreMetrics::new();
    let mut cursor = RingCursor::new();
    cursor.take_snapshot(Lsn::new(50), 3);
    producers[0].emit(make_event(1));
    producers[0].emit(make_event(3));
    let drained = cursor.drain(&mut consumers[0], &metrics, 0, 3);
    assert!(drained.dropped);
    assert_eq!(cursor.settled_bound(), None);
}
