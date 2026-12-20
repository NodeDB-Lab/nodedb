// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn event(sequence: u64, lsn: u64) -> CdcEvent {
    CdcEvent {
        sequence,
        partition: 0,
        collection: "test".into(),
        op: "INSERT".into(),
        row_id: format!("row-{sequence}"),
        event_time: u64::MAX,
        lsn,
        index: lsn,
        epoch: 0,
        database_id: crate::types::DatabaseId::new(7),
        tenant_id: 1,
        new_value: None,
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: crate::event::EventSource::User,
    }
}

#[test]
fn transaction_siblings_at_one_index_remain_independently_readable() {
    let buffer = StreamBuffer::new("test".into(), RetentionConfig::default());
    buffer.push(event(1, 10));
    buffer.push(event(2, 10));
    assert_eq!(buffer.read_from(CdcOffset::new(10, 1), 1)[0].sequence, 2);
    assert!(buffer.read_from(CdcOffset::new(10, 2), 1).is_empty());
}

#[test]
fn partition_tails_keep_the_exact_position_after_eviction() {
    let buffer = StreamBuffer::new(
        "test".into(),
        RetentionConfig {
            max_events: 1,
            max_age_secs: u64::MAX / 1000,
        },
    );
    buffer.push(event(1, 10));
    buffer.push(event(2, 10));
    assert_eq!(buffer.partition_tails()[&0], CdcOffset::new(10, 2));
}

#[test]
fn positions_are_ordered_and_exact_positions_are_deduplicated() {
    let buffer = StreamBuffer::new("topic:test".into(), RetentionConfig::default());
    buffer.push(event(3, 30));
    buffer.push(event(1, 10));
    buffer.push(event(2, 20));
    buffer.push(event(2, 20));

    let events = buffer.read_from(CdcOffset::ZERO, 16);
    assert_eq!(events.len(), 3);
    assert_eq!(
        events
            .iter()
            .map(|event| event.position())
            .collect::<Vec<_>>(),
        vec![
            CdcOffset::new(10, 1),
            CdcOffset::new(20, 2),
            CdcOffset::new(30, 3)
        ]
    );
    assert_eq!(buffer.total_pushed(), 3);
}

#[test]
fn partition_reads_share_event_arcs() {
    let buffer = StreamBuffer::new("test".into(), RetentionConfig::default());
    let shared = Arc::new(event(1, 10));
    buffer.push(Arc::clone(&shared));
    let read = buffer
        .read_partition_from(0, CdcOffset::ZERO, 1)
        .pop()
        .unwrap();
    assert!(Arc::ptr_eq(&shared, &read));
}

#[tokio::test]
async fn push_notifies_waiters_after_unlock() {
    let buffer = Arc::new(StreamBuffer::new(
        "notify_test".into(),
        RetentionConfig::default(),
    ));
    let notifier = buffer.notifier();
    let notified = notifier.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let pushed = buffer.push(event(1, 10));
    assert_eq!(pushed, 0);
    notified.await;

    let events = buffer.read_partition_from(0, CdcOffset::ZERO, 10);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].position(), CdcOffset::new(10, 1));
}
