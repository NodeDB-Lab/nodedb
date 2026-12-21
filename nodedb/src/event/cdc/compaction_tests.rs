use super::super::buffer::StreamBuffer;
use super::super::event::CdcEvent;
use super::super::stream_def::RetentionConfig;

fn make_event(seq: u64, key_val: &str, op: &str) -> CdcEvent {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    CdcEvent {
        sequence: seq,
        partition: 0,
        collection: "users".into(),
        op: op.into(),
        row_id: format!("row-{seq}"),
        event_time: now_ms,
        lsn: seq * 10,
        index: seq * 10,
        epoch: 0,
        database_id: crate::types::DatabaseId::new(7),
        tenant_id: 1,
        new_value: Some(serde_json::json!({"id": key_val, "name": format!("v{seq}")})),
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
fn compact_deduplicates_by_key() {
    let buf = StreamBuffer::new(
        "test".into(),
        RetentionConfig {
            max_events: 1000,
            max_age_secs: 3600,
        },
    );

    // Three updates to the same key "alice"
    buf.push(make_event(1, "alice", "INSERT"));
    buf.push(make_event(2, "alice", "UPDATE"));
    buf.push(make_event(3, "alice", "UPDATE"));
    // One event for key "bob"
    buf.push(make_event(4, "bob", "INSERT"));

    assert_eq!(buf.len(), 4);

    let removed = buf.compact("id", 86_400);
    assert_eq!(removed, 2); // Two older "alice" events removed.
    assert_eq!(buf.len(), 2); // Latest "alice" + "bob" remain.

    let events = buf.read_from(super::super::offset::CdcOffset::ZERO, 10);
    // Latest alice (seq 3) and bob (seq 4) remain.
    assert_eq!(events.len(), 2);
}

#[test]
fn compact_retains_tombstones_within_grace_period() {
    let buf = StreamBuffer::new(
        "test".into(),
        RetentionConfig {
            max_events: 1000,
            max_age_secs: 3600,
        },
    );

    buf.push(make_event(1, "alice", "INSERT"));
    buf.push(make_event(2, "alice", "DELETE")); // Tombstone

    // Grace period is 86400s — tombstone is recent, should be kept.
    let removed = buf.compact("id", 86_400);
    assert_eq!(removed, 1); // Only the INSERT removed (DELETE is latest).
    assert_eq!(buf.len(), 1); // Tombstone remains.
}
